namespace GraphlessDB.Query
{
    public sealed class IntFilter : IValueFilter
    {
        public int? Eq { get; set; }
        public int? Ge { get; set; }
        public int? Gt { get; set; }
        public int? Le { get; set; }
        public int? Lt { get; set; }
    }
}
