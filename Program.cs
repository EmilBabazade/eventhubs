using System.Text;
using Azure.Identity;
using Azure.Messaging.EventHubs;
using Azure.Messaging.EventHubs.Consumer;
using Azure.Messaging.EventHubs.Producer;

var namespaceURL = "urlomysecretnamespace.servicebus.windows.net";
var eventHubName = "myEventHub";

var credential = new DefaultAzureCredential(
    new DefaultAzureCredentialOptions
    {
        ExcludeEnvironmentCredential = true,
        ExcludeManagedIdentityCredential = true
    });

var producerClient = new EventHubProducerClient(namespaceURL, eventHubName, credential);
var eventCount = 3;
using var eventBatch = await producerClient.CreateBatchAsync();
var random = new Random();
for (int i = 0; i < eventCount; i++)
{
    var rndNum = random.Next(1, 101);
    var eventBody = $"Event {rndNum}";
    if (!eventBatch.TryAdd(new EventData(Encoding.UTF8.GetBytes(eventBody))))
    {
        throw new Exception($"Event {i} is too large for the batch and cannot be sent.");
    }
}

try
{
    await producerClient.SendAsync(eventBatch);
    Console.WriteLine($"A batch of {eventCount} events has been published.");
    Console.WriteLine("Press Enter to retrieve and print the events...");
    Console.ReadLine();
}
finally
{
    await producerClient.DisposeAsync();
}

Console.Clear();
Console.WriteLine("Retrieving all events from the hub...");
await using var consumerClient = new EventHubConsumerClient(EventHubConsumerClient.DefaultConsumerGroupName, namespaceURL, eventHubName, credential);
long totalEventCount = 0;
string[] partitionIds = await consumerClient.GetPartitionIdsAsync();
foreach (var partitionId in partitionIds)
{
    var props = await consumerClient.GetPartitionPropertiesAsync(partitionId);
    if (!props.IsEmpty && props.LastEnqueuedSequenceNumber >= props.BeginningSequenceNumber)
    {
        totalEventCount += props.LastEnqueuedSequenceNumber - props.BeginningSequenceNumber + 1;
    }
}

var retrievedCount = 0;
await foreach (PartitionEvent pe in consumerClient.ReadEventsAsync(startReadingAtEarliestEvent: true))
{
    if (pe.Data == null)
    {
        continue;
    }

    var body = Encoding.UTF8.GetString(pe.Data.EventBody.ToArray());
    Console.WriteLine($"Retrieved event: {body}");
    retrievedCount++;
    if (retrievedCount >= totalEventCount)
    {
        Console.WriteLine("Done retrieving events. Press Enter to exit...");
        Console.ReadLine();
        return;
    }
}