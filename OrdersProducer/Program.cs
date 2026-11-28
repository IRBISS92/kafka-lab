using Confluent.Kafka;

var config = new ProducerConfig
{
    BootstrapServers = "localhost:9092"   // адрес любого брокера кластера
};

// <string, string> — типы ключа и значения сообщения
using var producer = new ProducerBuilder<string, string>(config).Build();

string[] customers = ["anna", "boris", "clara"];

for (var i = 1; i <= 9; i++)
{
    var message = new Message<string, string>
    {
        Key = customers[i % 3],        // ключ: по нему Kafka выбирает партицию
        Value = $"Заказ №{i}"          // значение: полезные данные
    };

    // ждём подтверждение брокера, что сообщение записано
    var result = await producer.ProduceAsync("orders", message);

    Console.WriteLine(
        $"{message.Key}: партиция {result.Partition.Value}, offset {result.Offset.Value}");
}