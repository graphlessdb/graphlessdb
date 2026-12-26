using Microsoft.Extensions.DependencyInjection;

namespace GraphlessDB
{
    public static class ServiceScopeExtensions
    {
        public static IGraphDB GraphDB(this IServiceScope source)
        {
            return source.ServiceProvider.GetRequiredService<IGraphDB>();
        }
    }
}
