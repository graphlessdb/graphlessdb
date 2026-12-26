using System;

namespace GraphlessDB.Query
{
    public sealed class DateTimeFilter : IValueFilter
    {
        public DateTime? Eq { get; set; }
        public DateTime? Ge { get; set; }
        public DateTime? Gt { get; set; }
        public DateTime? Le { get; set; }
        public DateTime? Lt { get; set; }
    }
}
