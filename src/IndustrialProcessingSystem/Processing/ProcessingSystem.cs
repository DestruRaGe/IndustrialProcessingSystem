using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Diagnostics;
using System.IO;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using System.Xml.Linq;
using IndustrialProcessingSystem.Models;

namespace IndustrialProcessingSystem.Processing
{
    // custom delegati za evente umesto generickog EventHandler<T>
    public delegate void JobCompletedHandler(object sender, JobEventArgs e);
    public delegate void JobFailedHandler(object sender, JobEventArgs e);

    // glavni sistem za obradu poslova, thread-safe
    public sealed class ProcessingSystem : IDisposable
    {
        // konfiguracija
        private readonly int _maxQueueSize;
        private readonly int _jobTimeoutMs;

        // red prioriteta, manji broj = veci prioritet
        private readonly PriorityQueue<(Job job, TaskCompletionSource<int> tcs, int retryCount), int> _queue = new PriorityQueue<(Job job, TaskCompletionSource<int> tcs, int retryCount), int>();
        private readonly object _queueLock = new object();
        private readonly SemaphoreSlim _jobSignal = new SemaphoreSlim(0);

        // za idempotentnost - cuvamo id-eve vec poslatih poslova
        private readonly HashSet<Guid> _submittedIds = new HashSet<Guid>();

        // za dohvatanje posla po id-u
        private readonly ConcurrentDictionary<Guid, Job> _allJobs = new ConcurrentDictionary<Guid, Job>();
        private readonly ConcurrentDictionary<Guid, JobHandle> _handles = new ConcurrentDictionary<Guid, JobHandle>();

        // lista zavrsenih poslova, koristimo je za izvestaj
        private readonly List<(Job job, bool success, double elapsedMs)> _completedJobs = new List<(Job job, bool success, double elapsedMs)>();
        private readonly object _completedLock = new object();

        // za pisanje u log fajl
        private readonly SemaphoreSlim _logLock = new SemaphoreSlim(1, 1);
        private readonly string _logFile;

        // tajmer za periodični izveštaj, cuva se poslednjih 10
        private readonly System.Timers.Timer _reportTimer;
        private int _reportSlot;
        private readonly object _reportLock = new object();

        // za gasenje sistema
        private readonly CancellationTokenSource _cts = new CancellationTokenSource();
        private bool _disposed;

        // eventi sa custom delegatima
        public event JobCompletedHandler? JobCompleted;
        public event JobFailedHandler? JobFailed;

        // workerCount - broj radnih niti, maxQueueSize - max poslova u redu
        public ProcessingSystem(
            int workerCount,
            int maxQueueSize,
            string logFile = "job_log.txt",
            int jobTimeoutMs = 2000)
        {
            _maxQueueSize = maxQueueSize;
            _logFile = logFile;
            _jobTimeoutMs = jobTimeoutMs;

            // pretplacujemo se na evente pomocu lambda izraza i asinhrono pisemo u fajl
            JobCompleted += async (_, e) =>
            {
                try { await LogAsync($"[{DateTime.Now:yyyy-MM-dd HH:mm:ss.fff}] [COMPLETED] {e.JobId}, {e.Result}"); }
                catch { /* zanemarujemo greske logovanja */ }
            };

            JobFailed += async (_, e) =>
            {
                try
                {
                    string status = e.IsAborted ? "ABORT" : "FAILED";
                    await LogAsync($"[{DateTime.Now:yyyy-MM-dd HH:mm:ss.fff}] [{status}] {e.JobId}, {e.Result}");
                }
                catch { /* zanemarujemo greske logovanja */ }
            };

            // pokrecemo radne taskove
            for (int i = 0; i < workerCount; i++)
                _ = Task.Run(() => WorkerLoopAsync(_cts.Token), _cts.Token);

            // izvestaj svakih minut, cuvamo poslednjih 10 fajlova
            _reportTimer = new System.Timers.Timer(60_000) { AutoReset = true };
            _reportTimer.Elapsed += (_, _) => GenerateReport();
            _reportTimer.Start();
        }

        // prima posao i vraca handle, null ako je red pun ili posao vec poslat
        public JobHandle? Submit(Job job)
        {
            lock (_queueLock)
            {
                // idempotentnost - isti posao ne sme biti izvršen vise puta
                if (_submittedIds.Contains(job.Id))
                    return _handles.TryGetValue(job.Id, out var existing) ? existing : null;

                // odbijamo ako je red pun
                if (_queue.Count >= _maxQueueSize)
                    return null;

                _submittedIds.Add(job.Id);
                _allJobs[job.Id] = job;

                var tcs = new TaskCompletionSource<int>(TaskCreationOptions.RunContinuationsAsynchronously);
                var handle = new JobHandle { Id = job.Id, Result = tcs.Task };
                _handles[job.Id] = handle;

                _queue.Enqueue((job, tcs, 0), job.Priority);
                _jobSignal.Release();

                return handle;
            }
        }

        // vraca prvih N poslova po prioritetu iz reda
        public IEnumerable<Job> GetTopJobs(int n)
        {
            lock (_queueLock)
            {
                return (
                    from item in _queue.UnorderedItems
                    orderby item.Priority
                    select item.Element.job
                ).Take(n).ToList();
            }
        }

        // vraca posao po id-u
        public Job? GetJob(Guid id)
        {
            _allJobs.TryGetValue(id, out var job);
            return job;
        }

        // petlja svake radne niti, ceka signal pa uzima posao iz reda
        private async Task WorkerLoopAsync(CancellationToken ct)
        {
            while (!ct.IsCancellationRequested)
            {
                try
                {
                    await _jobSignal.WaitAsync(ct);

                    (Job job, TaskCompletionSource<int> tcs, int retryCount) item;
                    lock (_queueLock)
                    {
                        if (!_queue.TryDequeue(out item, out _))
                            continue;
                    }

                    await ProcessWithRetryAsync(item.job, item.tcs, item.retryCount);
                }
                catch (OperationCanceledException) { break; }
                catch (Exception ex)
                {
                    Console.Error.WriteLine($"[Worker] Neočekivana greška: {ex.Message}");
                }
            }
        }

        // izvrsava posao sa retry logikom, max 3 pokusaja
        private async Task ProcessWithRetryAsync(Job job, TaskCompletionSource<int> tcs, int retryCount)
        {
            var sw = Stopwatch.StartNew();
            bool timedOut = false;
            int result = -1;

            try
            {
                using var execCts = new CancellationTokenSource();
                var executeTask = ExecuteJobAsync(job, execCts.Token);
                var timeoutTask = Task.Delay(_jobTimeoutMs, CancellationToken.None);

                var winner = await Task.WhenAny(executeTask, timeoutTask);
                sw.Stop();

                if (winner == timeoutTask)
                {
                    timedOut = true;
                    // otkazujemo izvrsavanje koje traje predugo
                    await execCts.CancelAsync();
                    // sprecavamo UnobservedTaskException
                    _ = executeTask.ContinueWith(_ => { }, TaskContinuationOptions.None);
                }
                else
                {
                    result = await executeTask; // moze baciti izuzetak, tretiramo kao neuspeh
                }
            }
            catch (Exception ex)
            {
                sw.Stop();
                timedOut = true;
                Console.Error.WriteLine($"[Job {job.Id}] Izuzetak tokom izvršavanja: {ex.Message}");
            }

            if (timedOut)
            {
                if (retryCount < 2)
                {
                    // jos ima pokusaja, vracamo u red
                    JobFailed?.Invoke(this, new JobEventArgs { JobId = job.Id, Result = -1, IsAborted = false });

                    lock (_queueLock)
                    {
                        _queue.Enqueue((job, tcs, retryCount + 1), job.Priority);
                        _jobSignal.Release();
                    }
                }
                else
                {
                    // sva 3 pokusaja iscrpljena, abortujemo
                    tcs.TrySetResult(-1);
                    RecordCompletion(job, false, sw.Elapsed.TotalMilliseconds);
                    JobFailed?.Invoke(this, new JobEventArgs { JobId = job.Id, Result = -1, IsAborted = true });
                }
            }
            else
            {
                tcs.TrySetResult(result);
                RecordCompletion(job, true, sw.Elapsed.TotalMilliseconds);
                JobCompleted?.Invoke(this, new JobEventArgs { JobId = job.Id, Result = result });
            }
        }

        // bira odgovarajuci procesor na osnovu tipa posla
        public static Task<int> ExecuteJobAsync(Job job, CancellationToken ct) =>
            job.Type switch
            {
                JobType.Prime => ExecutePrimeAsync(job.Payload, ct),
                JobType.IO    => ExecuteIOAsync(job.Payload, ct),
                _             => throw new NotSupportedException($"Nepoznat tip posla: {job.Type}")
            };

        // broji proste brojeve do zadatog limita, paralelno na vise niti
        // payload format: "numbers:10_000,threads:3"
        public static Task<int> ExecutePrimeAsync(string payload, CancellationToken ct)
        {
            var (limit, threads) = ParsePrimePayload(payload);

            return Task.Run(() =>
            {
                int count = 0;
                var ranges = SplitRange(2, limit, threads);

                Parallel.ForEach(
                    ranges,
                    new ParallelOptions { MaxDegreeOfParallelism = threads, CancellationToken = ct },
                    range =>
                    {
                        int local = 0;
                        for (int n = range.start; n <= range.end; n++)
                        {
                            ct.ThrowIfCancellationRequested();
                            if (IsPrime(n)) local++;
                        }
                        Interlocked.Add(ref count, local);
                    });

                return count;
            }, ct);
        }

        // simulira IO kašnjenje pomocu Thread.Sleep, vraca random broj iz [0, 100]
        // payload format: "delay:1_000"
        public static Task<int> ExecuteIOAsync(string payload, CancellationToken ct) =>
            Task.Run(() =>
            {
                int delayMs = ParseIOPayload(payload);
                Thread.Sleep(delayMs);
                return Random.Shared.Next(0, 101);
            }, ct);

        // parsira payload za Prime posao, stezemo broj niti na [1,8]
        public static (int limit, int threads) ParsePrimePayload(string payload)
        {
            var parts = payload.Split(',');
            int limit   = int.Parse(parts[0].Split(':')[1].Replace("_", ""));
            int threads = int.Parse(parts[1].Split(':')[1].Replace("_", ""));
            threads = Math.Clamp(threads, 1, 8);
            return (limit, threads);
        }

        // parsira payload za IO posao
        public static int ParseIOPayload(string payload)
        {
            return int.Parse(payload.Split(':')[1].Replace("_", ""));
        }

        // deli opseg [from, to] na 'parts' jednakih delova za paralelno racunanje
        public static IEnumerable<(int start, int end)> SplitRange(int from, int to, int parts)
        {
            if (parts <= 0) throw new ArgumentException("parts mora biti > 0");
            int size = Math.Max(1, (to - from + 1) / parts);
            for (int i = 0; i < parts; i++)
            {
                int start = from + i * size;
                int end   = (i == parts - 1) ? to : start + size - 1;
                if (start > to) yield break;
                yield return (start, end);
            }
        }

        // proverava da li je broj prost
        public static bool IsPrime(int n)
        {
            if (n < 2) return false;
            if (n == 2) return true;
            if (n % 2 == 0) return false;
            for (int i = 3; (long)i * i <= n; i += 2)
                if (n % i == 0) return false;
            return true;
        }

        // dodaje zavrseni posao u listu za izvestaj
        private void RecordCompletion(Job job, bool success, double elapsedMs)
        {
            lock (_completedLock)
                _completedJobs.Add((job, success, elapsedMs));
        }

        // generise XML izvestaj, cuva poslednjih 10 u kružnom baferu (slot 0-9)
        public void GenerateReport(string? outputDir = null)
        {
            List<(Job job, bool success, double elapsedMs)> snapshot;
            lock (_completedLock)
                snapshot = new List<(Job job, bool success, double elapsedMs)>(_completedJobs);

            int slot;
            lock (_reportLock)
            {
                slot = _reportSlot % 10;
                _reportSlot++;
            }

            // LINQ upiti za statistiku - query syntax
            var completedByType = (
                from x in snapshot
                where x.success
                group x by x.job.Type into g
                select new { Type = g.Key, Count = g.Count() }
            ).ToList();

            var avgTimeByType = (
                from x in snapshot
                where x.success
                group x by x.job.Type into g
                select new { Type = g.Key, AvgMs = g.Average(x => x.elapsedMs) }
            ).ToList();

            var failedByType = (
                from x in snapshot
                where !x.success
                group x by x.job.Type into g
                orderby g.Key.ToString()
                select new { Type = g.Key, Count = g.Count() }
            ).ToList();

            // pravimo XML
            var report = new XElement("Report",
                new XAttribute("GeneratedAt", DateTime.Now.ToString("yyyy-MM-dd HH:mm:ss")),
                new XAttribute("Slot", slot),

                new XElement("CompletedByType",
                    completedByType.Select(x =>
                        new XElement("Type",
                            new XAttribute("Name", x.Type),
                            new XAttribute("Count", x.Count)))),

                new XElement("AverageExecutionTimeByType",
                    avgTimeByType.Select(x =>
                        new XElement("Type",
                            new XAttribute("Name", x.Type),
                            new XAttribute("AvgMs", x.AvgMs.ToString("F2"))))),

                new XElement("FailedByType",
                    failedByType.Select(x =>
                        new XElement("Type",
                            new XAttribute("Name", x.Type),
                            new XAttribute("Count", x.Count)))));

            string dir = outputDir ?? Directory.GetCurrentDirectory();
            string filename = Path.Combine(dir, $"report_{slot}.xml");
            new XDocument(new XDeclaration("1.0", "utf-8", null), report).Save(filename);

            Console.WriteLine($"[Report] Written → {filename}");
        }

        // asinhrono pisanje u log fajl, koristimo semafor da ne bi doslo do konflikta
        private async Task LogAsync(string message)
        {
            await _logLock.WaitAsync();
            try
            {
                await File.AppendAllTextAsync(_logFile, message + Environment.NewLine);
            }
            finally
            {
                _logLock.Release();
            }
        }

        // oslobadjamo resurse
        public void Dispose()
        {
            if (_disposed) return;
            _disposed = true;

            _reportTimer.Stop();
            _reportTimer.Dispose();
            _cts.Cancel();
            _cts.Dispose();
            _jobSignal.Dispose();
            _logLock.Dispose();
        }
    }
}
