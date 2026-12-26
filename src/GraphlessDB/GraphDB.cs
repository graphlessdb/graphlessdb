using GraphlessDB.Query;
using GraphlessDB.Query.Services;

namespace GraphlessDB
{
    public sealed record GraphDB(
        IGraphQueryExecutionService QueryExecutionService,
        IGraphNodeFilterService NodeFilterService,
        IGraphHouseKeepingService HouseKeepingService) : IGraphDB;
}
