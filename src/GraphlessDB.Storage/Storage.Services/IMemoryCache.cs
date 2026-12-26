namespace GraphlessDB.Storage.Services
{
    public interface IMemoryCache
    {
        bool TryGetValue(object key, out object? value);

        bool TryRemove(object key, out object? value);

        void AddOrUpdate(object key, object value);
    }
}
