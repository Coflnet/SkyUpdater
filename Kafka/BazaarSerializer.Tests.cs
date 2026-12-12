using System;
using System.Linq;
using Coflnet.Sky.Core;
using dev;
using NUnit.Framework;

namespace Coflnet.Sky.Updater;

public class BazaarSerializerTests
{
    [Test]
    public void FullSnapshotFitsProducerLimitAndRoundTripsThroughExistingReader()
    {
        double[] prices = [1, 123, 123.5, 245.1, 2479.9, 2500, 2500.5, 3000.1, 3001, 65535, 65536, 16777217, 16777217.1, uint.MaxValue, 4294967296.1];
        var product = new ProductInfo
        {
            ProductId = "ENCHANTED_OBSIDIAN",
            QuickStatus = new QuickStatus { ProductId = "ENCHANTED_OBSIDIAN", BuyPrice = 2482.6 },
            BuySummery = prices.Select(p => new BuyOrder { Amount = 1234, Orders = 5, PricePerUnit = p }).ToList(),
            SellSummary = prices.Select(p => new SellOrder { Amount = 2345, Orders = 6, PricePerUnit = p }).ToList()
        };
        var snapshot = new BazaarPull { Timestamp = DateTime.UtcNow, Products = Enumerable.Repeat(product, 2200).ToList() };
        var standard = SerializerFactory.GetSerializer<BazaarPull>();
        var original = standard.Serialize(snapshot, default);
        var compact = new BazaarSerializer().Serialize(snapshot, default);
        var restored = SerializerFactory.GetDeserializer<BazaarPull>().Deserialize(compact, false, default);

        Assert.That(original.Length, Is.GreaterThan(1_000_000));
        Assert.That(compact.Length, Is.LessThan(990_000));
        Assert.That(standard.Serialize(restored, default).SequenceEqual(original), Is.True);
    }
}
