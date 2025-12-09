using Azure.Storage.Queues;
using Azure.Storage.Queues.Models;
using System;
using System.Threading.Tasks;

class Program
{
    private const string connectionString = "YOUR_STORAGE_CONNECTION_STRING";

    private static QueueClient highQueue = new QueueClient(connectionString, "high-priority");
    private static QueueClient mediumQueue = new QueueClient(connectionString, "medium-priority");
    private static QueueClient lowQueue = new QueueClient(connectionString, "low-priority");

    private static int highProcessed = 0;
    private static int mediumProcessed = 0;
    private static int lowProcessed = 0;

    static async Task Main()
    {
        await highQueue.CreateIfNotExistsAsync();
        await mediumQueue.CreateIfNotExistsAsync();
        await lowQueue.CreateIfNotExistsAsync();

        Console.WriteLine("=== Priority Task Queue System ===");

        _ = Task.Run(TaskProcessor);

        while (true)
        {
            Console.Write("Введіть задачу: ");
            string taskText = Console.ReadLine();

            Console.Write("Виберіть пріоритет (high / medium / low): ");
            string priority = Console.ReadLine().ToLower();

            await AddTask(taskText, priority);

            Console.WriteLine("Задачу додано!\n");
        }
    }

    private static async Task AddTask(string text, string priority)
    {
        switch (priority)
        {
            case "high":
                await highQueue.SendMessageAsync(text);
                break;

            case "medium":
                await mediumQueue.SendMessageAsync(text);
                break;

            case "low":
                await lowQueue.SendMessageAsync(text);
                break;

            default:
                Console.WriteLine("Невідомий пріоритет — задача не додана.");
                break;
        }
    }

    private static async Task TaskProcessor()
    {
        while (true)
        {
            QueueMessage msg = null;
            string source = "";

            msg = await ReceiveMessage(highQueue);
            if (msg != null) source = "HIGH";

            if (msg == null)
            {
                msg = await ReceiveMessage(mediumQueue);
                if (msg != null) source = "MEDIUM";
            }

            if (msg == null)
            {
                msg = await ReceiveMessage(lowQueue);
                if (msg != null) source = "LOW";
            }

            if (msg != null)
            {
                Console.ForegroundColor = ConsoleColor.Cyan;
                Console.WriteLine($"\nОбробка задачі [{source}]: {msg.MessageText}");
                Console.ResetColor();

                await Task.Delay(2500);

                await DeleteMessage(source, msg);

                Console.WriteLine($"Завершено! (HIGH={highProcessed}, MEDIUM={mediumProcessed}, LOW={lowProcessed})\n");
            }

            await Task.Delay(500);
        }
    }
    private static async Task<QueueMessage> ReceiveMessage(QueueClient queue)
    {
        var response = await queue.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
        return response.Value;
    }
    private static async Task DeleteMessage(string source, QueueMessage msg)
    {
        switch (source)
        {
            case "HIGH":
                await highQueue.DeleteMessageAsync(msg.MessageId, msg.PopReceipt);
                highProcessed++;
                break;

            case "MEDIUM":
                await mediumQueue.DeleteMessageAsync(msg.MessageId, msg.PopReceipt);
                mediumProcessed++;
                break;

            case "LOW":
                await lowQueue.DeleteMessageAsync(msg.MessageId, msg.PopReceipt);
                lowProcessed++;
                break;
        }
    }
}