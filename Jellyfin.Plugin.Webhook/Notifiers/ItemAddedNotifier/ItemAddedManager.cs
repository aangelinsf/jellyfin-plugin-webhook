using System;
using System.Collections.Concurrent;
using System.Threading;
using System.Threading.Tasks;
using Jellyfin.Plugin.Webhook.Destinations;
using Jellyfin.Plugin.Webhook.Helpers;
using Jellyfin.Plugin.Webhook.Models;
using MediaBrowser.Controller;
using MediaBrowser.Controller.Entities;
using MediaBrowser.Controller.Library;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;

namespace Jellyfin.Plugin.Webhook.Notifiers.ItemAddedNotifier;

/// <inheritdoc />
public class ItemAddedManager : IItemAddedManager
{
    private const int MaxRetries = 10;
    private readonly ILogger<ItemAddedManager> _logger;
    private readonly ILibraryManager _libraryManager;
    private readonly IServerApplicationHost _applicationHost;
    private readonly ConcurrentDictionary<Guid, QueuedItemContainer> _itemProcessQueue;
    private int _isProcessing;

    /// <summary>
    /// Initializes a new instance of the <see cref="ItemAddedManager"/> class.
    /// </summary>
    /// <param name="logger">Instance of the <see cref="ILogger{ItemAddedManager}"/> interface.</param>
    /// <param name="libraryManager">Instance of the <see cref="ILibraryManager"/> interface.</param>
    /// <param name="applicationHost">Instance of the <see cref="IServerApplicationHost"/> interface.</param>
    public ItemAddedManager(
        ILogger<ItemAddedManager> logger,
        ILibraryManager libraryManager,
        IServerApplicationHost applicationHost)
    {
        _logger = logger;
        _libraryManager = libraryManager;
        _applicationHost = applicationHost;
        _itemProcessQueue = new ConcurrentDictionary<Guid, QueuedItemContainer>();
    }

    /// <inheritdoc />
    public async Task ProcessItemsAsync()
    {
        _logger.LogDebug("ProcessItemsAsync");

        // Guard against the periodic timer and the scheduled task draining the queue
        // simultaneously, which could double-send a notification for the same item.
        // If a drain is already in progress, skip this overlapping invocation.
        if (Interlocked.CompareExchange(ref _isProcessing, 1, 0) == 1)
        {
            return;
        }

        try
        {
            // Attempt to process all items in queue.
            var currentItems = _itemProcessQueue.ToArray();
            if (currentItems.Length == 0)
            {
                return;
            }

            var scope = _applicationHost.ServiceProvider!.CreateAsyncScope();
            await using (scope.ConfigureAwait(false))
            {
                var webhookSender = scope.ServiceProvider.GetRequiredService<IWebhookSender>();
                foreach (var (key, container) in currentItems)
                {
                    var item = _libraryManager.GetItemById(key);
                    if (item is null)
                    {
                        // Item no longer exists; drop it and keep processing the rest of the queue.
                        _itemProcessQueue.TryRemove(key, out _);
                        continue;
                    }

                    _logger.LogDebug("Item {ItemName}", item.Name);

                    // Matched content (movies/shows/music) may not have its metadata yet, so give it a
                    // few retries to let provider ids populate. Home videos / personal media never get
                    // provider ids, so don't make them wait the full retry cycle — send on first pass.
                    var awaitsMetadata = item.GetType() != typeof(Video);
                    if (awaitsMetadata && item.ProviderIds.Keys.Count == 0 && container.RetryCount < MaxRetries)
                    {
                        _logger.LogDebug("Requeue {ItemName}, no provider ids", item.Name);
                        container.RetryCount++;
                        _itemProcessQueue.AddOrUpdate(key, container, (_, _) => container);
                        continue;
                    }

                    _logger.LogDebug("Notifying for {ItemName}", item.Name);

                    // Send notification to each configured destination.
                    var dataObject = DataObjectHelpers
                        .GetBaseDataObject(_applicationHost, NotificationType.ItemAdded)
                        .AddBaseItemData(item);

                    var itemType = item.GetType();
                    await webhookSender.SendNotification(NotificationType.ItemAdded, dataObject, itemType)
                        .ConfigureAwait(false);

                    // Remove item from queue.
                    _itemProcessQueue.TryRemove(key, out _);
                }
            }
        }
        finally
        {
            Interlocked.Exchange(ref _isProcessing, 0);
        }
    }

    /// <inheritdoc />
    public void AddItem(BaseItem item)
    {
        _itemProcessQueue.TryAdd(item.Id, new QueuedItemContainer(item.Id));
        _logger.LogDebug("Queued {ItemName} for notification", item.Name);
    }
}
