namespace GraphlessDB.Query
{
    public sealed class StringFilter : IValueFilter
    {
        public string? Eq { get; set; }
        public string? Ne { get; set; }
        public string? Le { get; set; }
        public string? Lt { get; set; }
        public string? Ge { get; set; }
        public string? Gt { get; set; }
        public string? Contains { get; set; }
        public string? NotContains { get; set; }
        public StringRange? Between { get; set; }
        public string? BeginsWith { get; set; }
        public string[]? BeginsWithAny { get; set; }
        public string[]? In { get; set; }
    }
}
