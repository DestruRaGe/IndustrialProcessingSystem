using System;

namespace IndustrialProcessingSystem.Models
{
    public class Job
    {
        public Guid Id { get; set; } = Guid.NewGuid();
        public JobType Type { get; set; }
        public string Payload { get; set; } = string.Empty;

        // manji broj znaci veci prioritet (1 = najvisi)
        public int Priority { get; set; }
    }
}
