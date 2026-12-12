using Confluent.Kafka;
using dev;
using MessagePack;

namespace Coflnet.Sky.Updater;

internal sealed class BazaarSerializer : ISerializer<BazaarPull>
{
    private static readonly MessagePackSerializerOptions Options = MessagePackSerializerOptions.Standard
        .WithCompression(MessagePackCompression.Lz4BlockArray);

    public byte[] Serialize(BazaarPull data, SerializationContext context) => MessagePackSerializer.Serialize(data, Options);
}
