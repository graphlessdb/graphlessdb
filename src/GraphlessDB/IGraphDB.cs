using GraphlessDB.Query;
using GraphlessDB.Query.Services;

namespace GraphlessDB
{
    public interface IGraphDB
    {
        IGraphQueryExecutionService QueryExecutionService { get; }

        IGraphNodeFilterService NodeFilterService { get; }

        IGraphHouseKeepingService HouseKeepingService { get; }
    }
}
