namespace Hemi.Application.KitchenDispatch;

public sealed record KitchenTask(string TaskId, string Station, int PreparationMinutes);
public sealed record KitchenOrder(string OrderId, IReadOnlyList<KitchenTask> Tasks);
public sealed record StationCapacity(string Station, int ParallelSlots, int BusyUntilMinute = 0);
public sealed record DispatchRequest(IReadOnlyList<KitchenOrder> Orders, IReadOnlyList<StationCapacity> Stations);
public sealed record ScheduledTask(string OrderId, string TaskId, string Station, int Slot, int StartMinute, int ReadyMinute);
public sealed record OrderTiming(string OrderId, int ReadyMinute, int ReadySkewMinutes);
public sealed record DispatchPlan(IReadOnlyList<ScheduledTask> Tasks, IReadOnlyList<OrderTiming> Orders);
public sealed record DispatchComparison(DispatchPlan Optimized, DispatchPlan Baseline);

// Pure snapshot planner: no kitchen commands or persistence.
public sealed class KitchenDispatchOptimizer
{
    public DispatchComparison Compare(DispatchRequest request)
    {
        ArgumentNullException.ThrowIfNull(request);
        if (request.Orders is null || request.Stations is null ||
            request.Orders.Count is < 1 or > 200 || request.Stations.Count is < 1 or > 32)
            throw new ArgumentException("Provide 1-200 orders and 1-32 stations.");
        var capacities = new Dictionary<string, StationCapacity>(StringComparer.OrdinalIgnoreCase);
        foreach (var s in request.Stations)
        {
            if (s is null || string.IsNullOrWhiteSpace(s.Station) || s.ParallelSlots is < 1 or > 32 ||
                s.BusyUntilMinute is < 0 or > 1440 || !capacities.TryAdd(s.Station, s))
                throw new ArgumentException("Invalid or duplicate station.");
        }
        var ids = new HashSet<string>(StringComparer.Ordinal);
        foreach (var order in request.Orders)
        {
            if (order is null || string.IsNullOrWhiteSpace(order.OrderId) || !ids.Add(order.OrderId) ||
                order.Tasks is null || order.Tasks.Count is < 1 or > 100)
                throw new ArgumentException("Invalid or duplicate order.");
            var taskIds = new HashSet<string>(StringComparer.Ordinal);
            foreach (var task in order.Tasks)
                if (task is null || string.IsNullOrWhiteSpace(task.TaskId) || !taskIds.Add(task.TaskId) ||
                    string.IsNullOrWhiteSpace(task.Station) || !capacities.ContainsKey(task.Station) ||
                    task.PreparationMinutes is < 1 or > 240)
                    throw new ArgumentException("Invalid task, duplicate task ID or unknown station.");
        }
        return new DispatchComparison(Build(request.Orders, capacities, true), Build(request.Orders, capacities, false));
    }

    private static DispatchPlan Build(IReadOnlyList<KitchenOrder> orders,
        Dictionary<string, StationCapacity> capacities, bool synchronize)
    {
        var slots = capacities.ToDictionary(x => x.Key,
            x => Enumerable.Repeat(x.Value.BusyUntilMinute, x.Value.ParallelSlots).ToArray(),
            StringComparer.OrdinalIgnoreCase);
        var tasks = new List<ScheduledTask>();
        var timings = new List<OrderTiming>();
        // FIFO across orders. Each station worker computes its earliest feasible schedule.
        foreach (var order in orders)
        {
            var partitions = order.Tasks.GroupBy(t => t.Station, StringComparer.OrdinalIgnoreCase)
                .Select(g => ScheduleStation(order.OrderId, capacities[g.Key].Station,
                    slots[g.Key], synchronize ? g.OrderByDescending(t => t.PreparationMinutes) : g))
                .ToArray();
            var target = partitions.SelectMany(x => x).Max(t => t.ReadyMinute);
            var reconciled = new List<ScheduledTask>();
            foreach (var partition in partitions)
            {
                // Delay each lane as a unit to align its final dish with the order target.
                foreach (var lane in partition.GroupBy(t => t.Slot))
                {
                    var shift = synchronize ? target - lane.Max(t => t.ReadyMinute) : 0;
                    foreach (var task in lane)
                    {
                        var adjusted = task with { StartMinute = task.StartMinute + shift, ReadyMinute = task.ReadyMinute + shift };
                        reconciled.Add(adjusted);
                        slots[task.Station][task.Slot] = adjusted.ReadyMinute;
                    }
                }
            }
            tasks.AddRange(reconciled);
            timings.Add(new OrderTiming(order.OrderId, target, target - reconciled.Min(t => t.ReadyMinute)));
        }
        return new DispatchPlan(tasks.OrderBy(t => t.StartMinute).ThenBy(t => t.OrderId, StringComparer.Ordinal)
            .ThenBy(t => t.TaskId, StringComparer.Ordinal).ToArray(), timings.ToArray());
    }

    private static ScheduledTask[] ScheduleStation(string orderId, string station, int[] availability,
        IEnumerable<KitchenTask> tasks)
    {
        var slots = (int[])availability.Clone();
        var result = new List<ScheduledTask>();
        foreach (var task in tasks)
        {
            var slot = Array.IndexOf(slots, slots.Min());
            var start = slots[slot];
            slots[slot] += task.PreparationMinutes;
            result.Add(new ScheduledTask(orderId, task.TaskId, station, slot, start, slots[slot]));
        }
        return result.ToArray();
    }
}
