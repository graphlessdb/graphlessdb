namespace GraphlessDB.Query
{
    public sealed record ValueFilterItem(string Name, IValueFilter Value)
    {
        public T Get<T>() where T : IValueFilter
        {
            return (T)Value;
        }
    }
}
