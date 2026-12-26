using System.Linq;

namespace GraphlessDB.Query
{
    public sealed class EnumFilter<T> : IHasValueFilter where T : struct
    {
        public T? Eq { get; set; }
        public T[]? In { get; set; }

        public IValueFilter GetValueFilter()
        {
            return new EnumFilter
            {
                Eq = Eq,
                In = In?.Cast<object>().ToArray()
            };
        }
    }

    public sealed class EnumFilter : IValueFilter
    {
        public object? Eq { get; set; }
        public object[]? In { get; set; }
    }
}
