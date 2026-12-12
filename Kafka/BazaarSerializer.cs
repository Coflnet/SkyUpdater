using Confluent.Kafka;
using dev;
using MessagePack;
using MessagePack.Formatters;
using MessagePack.Resolvers;

namespace Coflnet.Sky.Updater;

// A full market snapshot exceeds the Kafka producer limit with every price written as float64.
// Keep one snapshot and the existing MessagePack schema. Readers accept all three numeric forms.
internal sealed class BazaarSerializer : ISerializer<BazaarPull>
{
    private static readonly MessagePackSerializerOptions Options = MessagePackSerializerOptions.Standard
        .WithResolver(CompositeResolver.Create(
            new IMessagePackFormatter[] { new OrderFormatter<BuyOrder>(), new OrderFormatter<SellOrder>() },
            new IFormatterResolver[] { StandardResolver.Instance }));

    public byte[] Serialize(BazaarPull data, SerializationContext context) => MessagePackSerializer.Serialize(data, Options);

    private sealed class OrderFormatter<T> : IMessagePackFormatter<T> where T : Order
    {
        public void Serialize(ref MessagePackWriter writer, T order, MessagePackSerializerOptions options)
        {
            writer.WriteArrayHeader(3);
            writer.Write(order.Amount);
            var price = order.PricePerUnit;
            if (price is > 0 and <= uint.MaxValue && price == (uint)price)
                writer.Write((uint)price);
            else if (price == (float)price)
                writer.Write((float)price);
            else
                writer.Write(price);
            writer.Write(order.Orders);
        }

        public T Deserialize(ref MessagePackReader reader, MessagePackSerializerOptions options)
            => StandardResolver.Instance.GetFormatterWithVerify<T>().Deserialize(ref reader, options);
    }
}
