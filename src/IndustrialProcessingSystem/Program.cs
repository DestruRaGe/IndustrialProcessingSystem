using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using IndustrialProcessingSystem.Config;
using IndustrialProcessingSystem.Models;
using IndustrialProcessingSystem.Processing;

Console.WriteLine("=== Industrial Processing System ===");

// ucitavamo konfiguraciju iz XML fajla
SystemConfiguration config;
try
{
    config = SystemConfiguration.LoadFromXml("SystemConfig.xml");
    Console.WriteLine($"[Config] Workers={config.WorkerCount}, MaxQueue={config.MaxQueueSize}, InitialJobs={config.InitialJobs.Count}");
}
catch (Exception ex)
{
    Console.Error.WriteLine($"[FATAL] Nije moguće učitati konfiguraciju: {ex.Message}");
    return;
}

// kreiramo sistem sa parametrima iz konfiguracije
using var system = new ProcessingSystem(
    workerCount: config.WorkerCount,
    maxQueueSize: config.MaxQueueSize,
    logFile: "job_log.txt");

// saljemo pocetne poslove iz XML-a
foreach (var job in config.InitialJobs)
{
    try
    {
        var handle = system.Submit(job);
        if (handle is not null)
            Console.WriteLine($"[Init] Poslat {job.Type} (P{job.Priority}) → {handle.Id}");
        else
            Console.WriteLine("[Init] Red je pun — posao odbijen.");
    }
    catch (Exception ex)
    {
        Console.Error.WriteLine($"[Init] Greška pri slanju posla: {ex.Message}");
    }
}

// pokrecemo niti koje nasumicno salju nove poslove
using var producerCts = new System.Threading.CancellationTokenSource();

string[] primePayloads = new string[] { "numbers:1000,threads:2", "numbers:5000,threads:4", "numbers:500,threads:1", "numbers:3000,threads:8" };
string[] ioPayloads    = new string[] { "delay:500", "delay:1500", "delay:2500", "delay:3000" };

var producerThreads = Enumerable.Range(0, config.WorkerCount).Select(i => new Thread(() =>
{
    var rnd = new Random();
    while (!producerCts.Token.IsCancellationRequested)
    {
        try
        {
            bool isPrime = rnd.NextDouble() < 0.5;
            var job = new Job
            {
                Type     = isPrime ? JobType.Prime : JobType.IO,
                Payload  = isPrime ? primePayloads[rnd.Next(primePayloads.Length)]
                                   : ioPayloads[rnd.Next(ioPayloads.Length)],
                Priority = rnd.Next(1, 6)
            };

            var handle = system.Submit(job);
            if (handle is null)
                Console.WriteLine($"[Producer-{i}] Red je pun — posao odbijen.");
            else
                Console.WriteLine($"[Producer-{i}] Poslat {job.Type} P{job.Priority} → {job.Id:D}");

            // cekamo nasumicno vreme pre sledeceg posla
            Thread.Sleep(rnd.Next(200, 1500));
        }
        catch (ThreadInterruptedException) { break; }
        catch (Exception ex)
        {
            Console.Error.WriteLine($"[Producer-{i}] Greška: {ex.Message}");
        }
    }
})
{
    IsBackground = true,
    Name = $"Producer-{i}"
}).ToList();

producerThreads.ForEach(t => t.Start());

Console.WriteLine("\nPritisnite [Enter] za zaustavljanje i generisanje finalnog izveštaja...\n");
Console.ReadLine();

// gasimo producer niti i generisemo finalni izvestaj
producerCts.Cancel();

Console.WriteLine("[Main] Generisanje finalnog izveštaja...");
system.GenerateReport();

Console.WriteLine("[Main] Završeno.");
