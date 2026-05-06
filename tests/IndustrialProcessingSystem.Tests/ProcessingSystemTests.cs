using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using System.Xml.Linq;
using IndustrialProcessingSystem.Config;
using IndustrialProcessingSystem.Models;
using IndustrialProcessingSystem.Processing;
using Xunit;

namespace IndustrialProcessingSystem.Tests
{
    public class ProcessingSystemTests
    {
        // koristimo manji timeout da testovi brze prolaze
        private const int FastTimeout = 300;

        private static ProcessingSystem MakeSys(int workers = 2, int maxQueue = 50)
        {
            var logFile = Path.GetTempFileName();
            return new ProcessingSystem(workers, maxQueue, logFile, FastTimeout);
        }

        // testovi za Submit

        [Fact]
        public void Submit_ReturnsNonNullHandle()
        {
            using var sys = MakeSys();
            var job = new Job { Type = JobType.IO, Payload = "delay:10", Priority = 1 };
            var handle = sys.Submit(job);
            Assert.NotNull(handle);
            Assert.Equal(job.Id, handle!.Id);
        }

        [Fact]
        public void Submit_RejectsWhenQueueFull()
        {
            using var sys = MakeSys(workers: 0, maxQueue: 3);
            for (int i = 0; i < 3; i++)
                sys.Submit(new Job { Type = JobType.IO, Payload = "delay:60000", Priority = 1 });
            var rejected = sys.Submit(new Job { Type = JobType.IO, Payload = "delay:10", Priority = 1 });
            Assert.Null(rejected);
        }

        [Fact]
        public void Submit_WithSameId_IsIdempotent()
        {
            using var sys = MakeSys();
            var job = new Job { Type = JobType.IO, Payload = "delay:10", Priority = 1 };
            var h1 = sys.Submit(job);
            var h2 = sys.Submit(job);
            Assert.NotNull(h1);
            Assert.NotNull(h2);
            Assert.Equal(h1!.Id, h2!.Id);
            Assert.Same(h1.Result, h2.Result);
        }

        // testovi za GetJob i GetTopJobs

        [Fact]
        public void GetJob_ReturnsSubmittedJob()
        {
            using var sys = MakeSys();
            var job = new Job { Type = JobType.IO, Payload = "delay:10", Priority = 2 };
            sys.Submit(job);
            var r = sys.GetJob(job.Id);
            Assert.NotNull(r);
            Assert.Equal(job.Id, r!.Id);
            Assert.Equal(2, r.Priority);
        }

        [Fact]
        public void GetJob_ReturnsNull_ForUnknownId()
        {
            using var sys = MakeSys();
            Assert.Null(sys.GetJob(Guid.NewGuid()));
        }

        [Fact]
        public void GetTopJobs_ReturnsJobsOrderedByPriority()
        {
            using var sys = MakeSys(workers: 0, maxQueue: 50);
            sys.Submit(new Job { Type = JobType.IO, Payload = "delay:10", Priority = 3 });
            sys.Submit(new Job { Type = JobType.IO, Payload = "delay:10", Priority = 1 });
            sys.Submit(new Job { Type = JobType.IO, Payload = "delay:10", Priority = 2 });
            var top2 = sys.GetTopJobs(2).ToList();
            Assert.Equal(2, top2.Count);
            Assert.Equal(1, top2[0].Priority);
            Assert.Equal(2, top2[1].Priority);
        }

        [Fact]
        public void GetTopJobs_WithNGreaterThanQueueSize_ReturnsAll()
        {
            using var sys = MakeSys(workers: 0, maxQueue: 50);
            sys.Submit(new Job { Type = JobType.IO, Payload = "delay:10", Priority = 1 });
            Assert.Single(sys.GetTopJobs(100));
        }

        // testovi za izvrsavanje poslova

        [Fact]
        public async Task IOJob_CompletesWithResultInRange()
        {
            using var sys = MakeSys();
            var job = new Job { Type = JobType.IO, Payload = "delay:10", Priority = 1 };
            int result = await sys.Submit(job)!.Result.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.InRange(result, 0, 100);
        }

        [Fact]
        public async Task PrimeJob_CountsPrimesCorrectly()
        {
            using var sys = MakeSys();
            var job = new Job { Type = JobType.Prime, Payload = "numbers:100,threads:2", Priority = 1 };
            int result = await sys.Submit(job)!.Result.WaitAsync(TimeSpan.FromSeconds(15));
            Assert.Equal(25, result);
        }

        // testovi za tajmaut, retry i abort

        [Fact]
        public async Task LongIOJob_TimesOutAndAborts()
        {
            using var sys = MakeSys(workers: 1);
            var aborts = new List<JobEventArgs>();
            sys.JobFailed += (_, e) => { if (e.IsAborted) aborts.Add(e); };

            var job = new Job { Type = JobType.IO, Payload = "delay:2000", Priority = 1 };
            int result = await sys.Submit(job)!.Result.WaitAsync(TimeSpan.FromSeconds(10));

            Assert.Equal(-1, result);
            Assert.Single(aborts);
            Assert.Equal(job.Id, aborts[0].JobId);
        }

        [Fact]
        public async Task Timeout_Fires2Failed1AbortEvents()
        {
            using var sys = MakeSys(workers: 1);
            var events = new List<JobEventArgs>();
            sys.JobFailed += (_, e) => events.Add(e);

            var job = new Job { Type = JobType.IO, Payload = "delay:2000", Priority = 1 };
            sys.Submit(job);

            await Task.Delay(FastTimeout * 4 + 600);

            Assert.Equal(3, events.Count);
            Assert.Equal(2, events.Count(e => !e.IsAborted));
            Assert.Equal(1, events.Count(e => e.IsAborted));
        }

        // testovi za evente

        [Fact]
        public async Task JobCompleted_FiresOnSuccessfulJob()
        {
            using var sys = MakeSys();
            var events = new List<JobEventArgs>();
            sys.JobCompleted += (_, e) => events.Add(e);

            var job = new Job { Type = JobType.IO, Payload = "delay:10", Priority = 1 };
            await sys.Submit(job)!.Result.WaitAsync(TimeSpan.FromSeconds(5));
            await Task.Delay(150);

            Assert.Single(events);
            Assert.Equal(job.Id, events[0].JobId);
            Assert.InRange(events[0].Result, 0, 100);
        }

        // testovi za pomocne staticke metode

        [Fact]
        public void IsPrime_KnownValues()
        {
            (int n, bool expected)[] cases = new (int, bool)[]
            {
                (0, false), (1, false), (2, true), (3, true), (4, false),
                (17, true), (18, false), (97, true), (100, false)
            };
            foreach (var (n, exp) in cases)
                Assert.Equal(exp, ProcessingSystem.IsPrime(n));
        }

        [Fact]
        public void ParsePrimePayload_Normal()
        {
            var (limit, threads) = ProcessingSystem.ParsePrimePayload("numbers:10_000,threads:3");
            Assert.Equal(10000, limit);
            Assert.Equal(3, threads);
        }

        [Fact]
        public void ParsePrimePayload_ClampThreadsToMax8()
        {
            var (_, hi) = ProcessingSystem.ParsePrimePayload("numbers:100,threads:99");
            Assert.Equal(8, hi);
        }

        [Fact]
        public void ParsePrimePayload_ClampThreadsToMin1()
        {
            var (_, lo) = ProcessingSystem.ParsePrimePayload("numbers:100,threads:0");
            Assert.Equal(1, lo);
        }

        [Fact]
        public void ParseIOPayload_UnderscoreInNumber()
        {
            Assert.Equal(1000, ProcessingSystem.ParseIOPayload("delay:1_000"));
        }

        [Fact]
        public void SplitRange_ContiguousAndCoversFullRange()
        {
            var ranges = ProcessingSystem.SplitRange(2, 100, 4).ToList();
            Assert.Equal(2, ranges.First().start);
            Assert.Equal(100, ranges.Last().end);
            for (int i = 1; i < ranges.Count; i++)
                Assert.Equal(ranges[i - 1].end + 1, ranges[i].start);
        }

        [Fact]
        public async Task ExecutePrimeAsync_PrimesUpTo50_Returns15()
        {
            int count = await ProcessingSystem.ExecutePrimeAsync("numbers:50,threads:2", CancellationToken.None);
            Assert.Equal(15, count);
        }

        [Fact]
        public async Task ExecuteIOAsync_ResultInRange()
        {
            int result = await ProcessingSystem.ExecuteIOAsync("delay:10", CancellationToken.None);
            Assert.InRange(result, 0, 100);
        }

        // testovi za izvestaj

        [Fact]
        public async Task GenerateReport_CreatesXmlFileWithCorrectRoot()
        {
            var tmpDir = Path.Combine(Path.GetTempPath(), Guid.NewGuid().ToString());
            Directory.CreateDirectory(tmpDir);
            try
            {
                using var sys = MakeSys();
                await sys.Submit(new Job { Type = JobType.IO, Payload = "delay:10", Priority = 1 })!
                         .Result.WaitAsync(TimeSpan.FromSeconds(5));
                await Task.Delay(100);

                sys.GenerateReport(tmpDir);

                var files = Directory.GetFiles(tmpDir, "report_*.xml");
                Assert.NotEmpty(files);
                var doc = XDocument.Load(files[0]);
                Assert.Equal("Report", doc.Root!.Name.LocalName);
            }
            finally { Directory.Delete(tmpDir, true); }
        }

        [Fact]
        public async Task GenerateReport_CircularSlots_Max10Files()
        {
            var dir = Path.Combine(Path.GetTempPath(), Guid.NewGuid().ToString());
            Directory.CreateDirectory(dir);
            try
            {
                using var sys = MakeSys();
                await sys.Submit(new Job { Type = JobType.IO, Payload = "delay:10", Priority = 1 })!
                         .Result.WaitAsync(TimeSpan.FromSeconds(5));

                for (int i = 0; i < 13; i++) sys.GenerateReport(dir);

                Assert.Equal(10, Directory.GetFiles(dir, "report_*.xml").Length);
            }
            finally { Directory.Delete(dir, true); }
        }

        // testovi za ucitavanje konfiguracije

        [Fact]
        public void LoadFromXml_ParsesAllFieldsCorrectly()
        {
            string xml = @"<?xml version=""1.0""?>
<SystemConfig>
  <WorkerCount>3</WorkerCount>
  <MaxQueueSize>50</MaxQueueSize>
  <Jobs>
    <Job Type=""Prime"" Payload=""numbers:1000,threads:2"" Priority=""1""/>
    <Job Type=""IO""    Payload=""delay:500""              Priority=""2""/>
  </Jobs>
</SystemConfig>";
            var path = Path.GetTempFileName();
            File.WriteAllText(path, xml);
            try
            {
                var cfg = SystemConfiguration.LoadFromXml(path);
                Assert.Equal(3, cfg.WorkerCount);
                Assert.Equal(50, cfg.MaxQueueSize);
                Assert.Equal(2, cfg.InitialJobs.Count);
                Assert.Equal(JobType.Prime, cfg.InitialJobs[0].Type);
                Assert.Equal(JobType.IO, cfg.InitialJobs[1].Type);
                Assert.Equal(1, cfg.InitialJobs[0].Priority);
            }
            finally { File.Delete(path); }
        }

        // testovi za thread safety

        [Fact]
        public void ConcurrentSubmit_FromManyThreads_NoExceptions()
        {
            using var sys = MakeSys(workers: 4, maxQueue: 500);
            var errors = new ConcurrentBag<Exception>();

            var threads = Enumerable.Range(0, 20).Select(_ => new Thread(() =>
            {
                try
                {
                    for (int i = 0; i < 10; i++)
                        sys.Submit(new Job { Type = JobType.IO, Payload = "delay:10", Priority = 1 });
                }
                catch (Exception ex) { errors.Add(ex); }
            })).ToList();

            threads.ForEach(t => t.Start());
            threads.ForEach(t => t.Join());
            Assert.Empty(errors);
        }
    }
}
