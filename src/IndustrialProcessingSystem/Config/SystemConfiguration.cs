using System;
using System.Collections.Generic;
using System.Xml.Linq;
using IndustrialProcessingSystem.Models;

namespace IndustrialProcessingSystem.Config
{
    public class SystemConfiguration
    {
        public int WorkerCount { get; set; }
        public int MaxQueueSize { get; set; }
        public List<Job> InitialJobs { get; set; } = new List<Job>();

        public static SystemConfiguration LoadFromXml(string path)
        {
            var doc = XDocument.Load(path);
            var root = doc.Root ?? throw new InvalidOperationException("Invalid XML: missing root.");

            var config = new SystemConfiguration
            {
                WorkerCount = int.Parse(root.Element("WorkerCount")!.Value),
                MaxQueueSize = int.Parse(root.Element("MaxQueueSize")!.Value)
            };

            var jobsEl = root.Element("Jobs");
            if (jobsEl != null)
            {
                foreach (var el in jobsEl.Elements("Job"))
                {
                    config.InitialJobs.Add(new Job
                    {
                        Id = Guid.NewGuid(),
                        Type = Enum.Parse<JobType>(el.Attribute("Type")!.Value, ignoreCase: true),
                        Payload = el.Attribute("Payload")!.Value,
                        Priority = int.Parse(el.Attribute("Priority")!.Value)
                    });
                }
            }

            return config;
        }
    }
}
