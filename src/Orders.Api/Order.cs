namespace OrderFlow.Orders;

public static class OrderStatus
{
    public const string Pending = "Pending";     // accepted, waiting for Inventory's decision
    public const string Confirmed = "Confirmed"; // stock reserved
    public const string Rejected = "Rejected";   // compensation: stock could not be reserved
}

public sealed class Order
{
    public Guid Id { get; set; }
    public string Sku { get; set; } = "";
    public int Quantity { get; set; }
    public DateTime CreatedAt { get; set; }
    public string Status { get; set; } = OrderStatus.Pending;
    public string? RejectionReason { get; set; }
}

/// <summary>
/// A message waiting to be published. Written in the same transaction as the business change,
/// so "order saved" and "event will be published" can never disagree.
/// </summary>
public sealed class OutboxMessage
{
    public long Seq { get; set; }
    public string Topic { get; set; } = "";
    public string Key { get; set; } = "";
    public string Payload { get; set; } = "";
    public DateTime CreatedAt { get; set; }
    public DateTime? PublishedAt { get; set; }
    public int Attempts { get; set; }
    public string? LastError { get; set; }
}
