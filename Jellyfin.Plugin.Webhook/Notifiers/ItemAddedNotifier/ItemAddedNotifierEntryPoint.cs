using System;
using System.Threading;
using System.Threading.Tasks;
using MediaBrowser.Controller.Library;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

namespace Jellyfin.Plugin.Webhook.Notifiers.ItemAddedNotifier;

/// <summary>
/// Notifier when a library item is added.
/// </summary>
public sealed class ItemAddedNotifierEntryPoint : IHostedService, IDisposable
{
    /// <summary>
    /// How often the queued-item processor runs. Kept short so notifications fire within
    /// seconds of an item being added, without relying on Jellyfin's task scheduler.
    /// </summary>
    private static readonly TimeSpan ProcessInterval = TimeSpan.FromSeconds(10);

    private readonly IItemAddedManager _itemAddedManager;
    private readonly ILibraryManager _libraryManager;
    private readonly ILogger<ItemAddedNotifierEntryPoint> _logger;

    private CancellationTokenSource? _cancellationTokenSource;
    private Task? _processTask;
    private bool _disposed;

    /// <summary>
    /// Initializes a new instance of the <see cref="ItemAddedNotifierEntryPoint"/> class.
    /// </summary>
    /// <param name="itemAddedManager">Instance of the <see cref="IItemAddedManager"/> interface.</param>
    /// <param name="libraryManager">Instance of the <see cref="ILibraryManager"/> interface.</param>
    /// <param name="logger">Instance of the <see cref="ILogger{ItemAddedNotifierEntryPoint}"/> interface.</param>
    public ItemAddedNotifierEntryPoint(
        IItemAddedManager itemAddedManager,
        ILibraryManager libraryManager,
        ILogger<ItemAddedNotifierEntryPoint> logger)
    {
        _itemAddedManager = itemAddedManager;
        _libraryManager = libraryManager;
        _logger = logger;
    }

    private void ItemAddedHandler(object? sender, ItemChangeEventArgs itemChangeEventArgs)
    {
        // Never notify on virtual items.
        if (itemChangeEventArgs.Item.IsVirtualItem)
        {
            return;
        }

        _itemAddedManager.AddItem(itemChangeEventArgs.Item);
    }

    /// <inheritdoc />
    public Task StartAsync(CancellationToken cancellationToken)
    {
        _libraryManager.ItemAdded += ItemAddedHandler;

        // Drain the queue on our own timer rather than depending on the
        // "Webhook Item Added Notifier" scheduled task, whose sub-minute interval
        // is not reliably honored by Jellyfin's scheduler (see issue #252).
        _cancellationTokenSource = new CancellationTokenSource();
        _processTask = ProcessQueueAsync(_cancellationTokenSource.Token);
        return Task.CompletedTask;
    }

    private async Task ProcessQueueAsync(CancellationToken cancellationToken)
    {
        using var timer = new PeriodicTimer(ProcessInterval);
        try
        {
            while (await timer.WaitForNextTickAsync(cancellationToken).ConfigureAwait(false))
            {
                try
                {
                    await _itemAddedManager.ProcessItemsAsync().ConfigureAwait(false);
                }
                catch (Exception ex)
                {
                    // Never let a single failure stop the processing loop.
                    _logger.LogError(ex, "Error processing queued added items");
                }
            }
        }
        catch (OperationCanceledException)
        {
            // Expected on shutdown.
        }
    }

    /// <inheritdoc />
    public async Task StopAsync(CancellationToken cancellationToken)
    {
        _libraryManager.ItemAdded -= ItemAddedHandler;

        if (_cancellationTokenSource is not null)
        {
            await _cancellationTokenSource.CancelAsync().ConfigureAwait(false);
        }

        if (_processTask is not null)
        {
            try
            {
                await _processTask.ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
                // Expected on shutdown.
            }
        }
    }

    /// <inheritdoc />
    public void Dispose()
    {
        if (_disposed)
        {
            return;
        }

        _cancellationTokenSource?.Dispose();
        _disposed = true;
        GC.SuppressFinalize(this);
    }
}
