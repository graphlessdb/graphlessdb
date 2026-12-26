using System;
using System.Security.Cryptography;
using System.Text;

namespace GraphlessDB.Domain.Graph
{
    public sealed class MutationId(string clientMutationId)
    {
        private const int MaxLength = 36;

        private int _index = -1;
        private readonly string _clientMutationId = clientMutationId;

        public static MutationId Create(string clientMutationId)
        {
            return new MutationId(clientMutationId);
        }

        public string Next()
        {
            _index++;

            var key = $"{_index}-{_clientMutationId}";
            return key.Length <= MaxLength
                ? key
                : $"{_index}-{Convert.ToHexString(SHA256.HashData(Encoding.UTF8.GetBytes(_clientMutationId)))}"[..MaxLength];
        }
    }
}
