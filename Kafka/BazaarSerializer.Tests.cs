using System;
using System.Linq;
using Coflnet.Sky.Core;
using dev;
using MessagePack;
using NUnit.Framework;

namespace Coflnet.Sky.Updater;

public class BazaarSerializerTests
{
    [Test]
    public void FullSnapshotFitsProducerLimitAndPreservesLegacyPayload()
    {
        double[] prices = [1, 123, 123.5, 245.1, 2479.9, 2500, 2500.5, 3000.1, 3001, 65535, 65536, 16777217, 16777217.1, uint.MaxValue, 4294967296.1];
        var random = new Random(1);
        double NextPrice(int product, int order) => product == 0
            ? prices[order]
            : Math.ScaleB(random.NextInt64(1L << 52, 1L << 53), -41);
        var products = Enumerable.Range(0, 2200).Select(i => new ProductInfo
        {
            ProductId = $"ENCHANTED_OBSIDIAN_{i}",
            QuickStatus = new QuickStatus { ProductId = $"ENCHANTED_OBSIDIAN_{i}", BuyPrice = 2482.6 },
            BuySummery = Enumerable.Range(0, prices.Length).Select(o => new BuyOrder { Amount = 1234, Orders = 5, PricePerUnit = NextPrice(i, o) }).ToList(),
            SellSummary = Enumerable.Range(0, prices.Length).Select(o => new SellOrder { Amount = 2345, Orders = 6, PricePerUnit = NextPrice(i, o) }).ToList()
        }).ToList();
        var snapshot = new BazaarPull { Timestamp = DateTime.UtcNow, Products = products };
        var standard = SerializerFactory.GetSerializer<BazaarPull>();
        var legacy = standard.Serialize(snapshot, default);
        var compressed = new BazaarSerializer().Serialize(snapshot, default);
        var options = MessagePackSerializerOptions.Standard.WithCompression(MessagePackCompression.Lz4BlockArray);

        Assert.That(legacy.Length, Is.GreaterThan(1_000_000));
        Assert.That(compressed.Length, Is.LessThan(990_000));
        foreach (var payload in new[] { compressed, legacy })
        {
            var restored = MessagePackSerializer.Deserialize<BazaarPull>(payload, options);
            Assert.That(standard.Serialize(restored, default).SequenceEqual(legacy), Is.True);
        }
    }
}
