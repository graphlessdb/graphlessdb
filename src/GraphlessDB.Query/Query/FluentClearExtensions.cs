using System.Threading;
using System.Threading.Tasks;

namespace GraphlessDB.Query
{
    public static class FluentClearExtensions
    {
        public static async Task ExecuteAsync(this FluentClear source, CancellationToken cancellationToken)
        {
            await source.GraphQueryService.ClearAsync(cancellationToken).ConfigureAwait(false);
        }
    }
}
