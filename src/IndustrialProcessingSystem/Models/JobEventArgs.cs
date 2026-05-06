using System;

namespace IndustrialProcessingSystem.Models
{
    public class JobEventArgs : EventArgs
    {
        public Guid JobId { get; set; }
        public int Result { get; set; }

        // true kada je job abortovan (3. neuspeh)
        public bool IsAborted { get; set; }
    }
}
