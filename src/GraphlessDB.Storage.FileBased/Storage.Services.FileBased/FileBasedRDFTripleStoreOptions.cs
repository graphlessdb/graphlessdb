namespace GraphlessDB.Storage.Services.FileBased
{
    public sealed class FileBasedRDFTripleStoreOptions
    {
        public FileBasedRDFTripleStoreOptions()
        {
            StoragePath = string.Empty;
        }

        public string StoragePath { get; set; }
    }
}
