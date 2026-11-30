using Hemi.Application.KitchenDispatch;

namespace Hemi.Presentation.Endpoints;

public static class KitchenDispatchEndpoints
{
    public static IEndpointRouteBuilder MapKitchenDispatchEndpoints(this IEndpointRouteBuilder app)
    {
        app.MapPost("/kitchen/dispatch/preview", (DispatchRequest request, KitchenDispatchOptimizer optimizer) =>
        {
            try { return Results.Ok(optimizer.Compare(request)); }
            catch (ArgumentException ex) { return Results.BadRequest(new { error = ex.Message }); }
        }).WithTags("Kitchen dispatch");
        return app;
    }
}
