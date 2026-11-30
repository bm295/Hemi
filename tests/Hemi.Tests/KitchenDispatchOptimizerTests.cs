using Hemi.Application.KitchenDispatch;
using Xunit;

namespace Hemi.Tests;

public sealed class KitchenDispatchOptimizerTests
{
    [Fact]
    public void AlignsIndependentStationsWithoutChangingFirstOrderReadyTime()
    {
        var result = new KitchenDispatchOptimizer().Compare(new DispatchRequest(
            [new("order", [new("steak", "Grill", 18), new("shrimp", "Seafood", 12), new("salad", "Salad", 5)])],
            [new("Grill", 1), new("Seafood", 1), new("Salad", 1)]));
        Assert.Equal(18, result.Optimized.Orders.Single().ReadyMinute);
        Assert.Equal(0, result.Optimized.Orders.Single().ReadySkewMinutes);
        Assert.Equal(13, result.Baseline.Orders.Single().ReadySkewMinutes);
        Assert.Equal(6, result.Optimized.Tasks.Single(t => t.TaskId == "shrimp").StartMinute);
    }

    [Fact]
    public void RespectsBusySlotsAndNeverOverlapsAcrossOrders()
    {
        var request = new DispatchRequest(
            [new("a", [new("1", "Grill", 8), new("2", "Grill", 3), new("3", "Grill", 5)]),
             new("b", [new("1", "grill", 4)])], [new("Grill", 2, 7)]);
        var result = new KitchenDispatchOptimizer().Compare(request);
        foreach (var plan in new[] { result.Optimized, result.Baseline })
        {
            Assert.Equal(4, plan.Tasks.Count);
            foreach (var lane in plan.Tasks.GroupBy(t => (t.Station, t.Slot)))
            {
                var end = 7;
                foreach (var task in lane.OrderBy(t => t.StartMinute))
                {
                    Assert.True(task.StartMinute >= end);
                    end = task.ReadyMinute;
                }
            }
        }
    }

    [Fact]
    public void RejectsDuplicateTasks()
    {
        Assert.Throws<ArgumentException>(() => new KitchenDispatchOptimizer().Compare(new DispatchRequest(
            [new("a", [new("1", "Grill", 8), new("1", "Grill", 3)])], [new("Grill", 1)])));
    }

    [Fact]
    public void RejectsUnknownStation()
    {
        Assert.Throws<ArgumentException>(() => new KitchenDispatchOptimizer().Compare(new DispatchRequest(
            [new("a", [new("1", "Other", 8)])], [new("Grill", 1)])));
    }
}
