using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Threading;
using System.Threading.Tasks;
using Coflnet.Sky.Core;
using Coflnet.Sky.Updater.Models;
using Confluent.Kafka;
using Moq;
using NUnit.Framework;
using SkyUpdater.Controllers;

namespace Coflnet.Sky.Updater.Tests;

/// <summary>
/// <c>/api/time</c> must answer on every replica, not only on the one running the fast updater
/// </summary>
[NonParallelizable]
public class UpdateTimeTests
{
    private DateTime lastPull;
    private DateTime lastPullComplete;
    private DateTime lastUpdateDone;
    private int updaterIndex;

    [SetUp]
    public void RememberStatics()
    {
        lastPull = Updater.LastPull;
        lastPullComplete = Updater.LastPullComplete;
        lastUpdateDone = Updater.lastUpdateDone;
        updaterIndex = Updater.updaterIndex;
        Updater.LastPull = default;
        Updater.LastPullComplete = default;
    }

    [TearDown]
    public void RestoreStatics()
    {
        Updater.LastPull = lastPull;
        Updater.LastPullComplete = lastPullComplete;
        Updater.lastUpdateDone = lastUpdateDone;
        Updater.updaterIndex = updaterIndex;
    }

    [Test]
    public async Task FullUpdaterReplicaAnswersWithoutTheFastUpdater()
    {
        // sky-updater-0 only runs full updates, the fast updater (and its first hand over) lives on sky-updater-2
        Updater.updaterIndex = 0;
        var snapshot = new DateTimeOffset(DateTime.UtcNow.AddSeconds(-5).Ticks / TimeSpan.TicksPerSecond * TimeSpan.TicksPerSecond, TimeSpan.Zero);
        Updater.lastUpdateDone = snapshot.LocalDateTime.AddMinutes(-1);

        await new FullUpdateReplica(snapshot).Update(false, new CancellationTokenSource(TimeSpan.FromSeconds(30)).Token);

        Assert.That(TimeEndpoint(), Is.EqualTo(snapshot.LocalDateTime + TimeSpan.FromSeconds(10)));
    }

    [Test]
    public void ReplicaWithoutRecentPullStillAnswersDefault()
    {
        Updater.RecordPull(DateTime.Now.AddMinutes(-3), DateTime.Now.AddMinutes(-3));

        Assert.That(TimeEndpoint(), Is.EqualTo(default(DateTime)));
    }

    private static DateTime TimeEndpoint() => new ApiController(null, null).LastUpdate();

    /// <summary>
    /// Full updater whose api answers with one empty page of the given snapshot
    /// </summary>
    private class FullUpdateReplica : Updater
    {
        private readonly DateTimeOffset snapshot;

        public FullUpdateReplica(DateTimeOffset snapshot)
            : base(null, Mock.Of<IItemSkinHandler>(), new ActivitySource("UpdateTimeTests"), null)
        {
            this.snapshot = snapshot;
        }

        protected override Task<AuctionPage> LoadPage(int page, DateTime latUpdate)
        {
            return Task.FromResult(new AuctionPage
            {
                WasSuccessful = true,
                Page = page,
                TotalPages = 1,
                _lastUpdated = snapshot.ToUnixTimeMilliseconds(),
                Auctions = new()
            });
        }

        protected override Task<int> Save(AuctionPage res, DateTime lastUpdate, AhStateSumary sumary, IProducer<string, SaveAuction> prod, ActivityContext pageSpanContext)
        {
            return Task.FromResult(0);
        }

        protected override Task<List<SaveAuction>> DownloadSoldAuctions() => Task.FromResult(new List<SaveAuction>());

        public override void AddSoldAuctions(List<SaveAuction> auctionsToAdd, Activity span) { }

        protected override IProducer<string, SaveAuction> GetP() => new UpdaterTests.FakeProducer();

        protected override IProducer<string, AhStateSumary> GetSumaryProducer() => Mock.Of<IProducer<string, AhStateSumary>>();
    }
}
