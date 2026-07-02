using System;
using System.IO;
using System.Net;
using System.Net.Sockets;
using System.Threading;
using System.Threading.Tasks;
using Xunit.Abstractions;

namespace NModbus.IntegrationTests.IPTransportTestProxies
{
    /// <summary>
    /// TCP proxy that delays the first response to force a timeout and retry,
    /// creating the production edge case where Response(1) arrives after Request(2).
    /// TCP guarantees order, but the master can still send Request(2) before Response(1) arrives.
    /// Sequence: Request(1) -> [hold Response(1)] -> Request(2) -> [release Response(1)] -> Response(2)
    /// </summary>
    internal sealed class LateResponseTcpProxy : IDisposable
    {
        private readonly TcpListener _proxyListener;
        private readonly IPEndPoint _slaveEndPoint;
        private readonly int _proxyPort;
        private readonly ITestOutputHelper _output;
        private CancellationTokenSource _cancellationTokenSource;
        private Task _proxyTask;

        public LateResponseTcpProxy(int proxyPort, IPEndPoint slaveEndPoint, ITestOutputHelper output = null)
        {
            _proxyPort = proxyPort;
            _slaveEndPoint = slaveEndPoint;
            _output = output;
            _proxyListener = new TcpListener(IPAddress.Loopback, proxyPort);
            _output?.WriteLine($"[LateResponseTcpProxy] Initialized on port {proxyPort}, will connect to {slaveEndPoint}");
        }

        public IPEndPoint ProxyEndPoint => new IPEndPoint(IPAddress.Loopback, _proxyPort);

        public void Start()
        {
            _cancellationTokenSource = new CancellationTokenSource();
            _proxyListener.Start();
            _proxyTask = Task.Run(() => AcceptConnectionsAsync(_cancellationTokenSource.Token));
            _output?.WriteLine($"[LateResponseTcpProxy] Started listening on port {_proxyPort}");
        }

        private async Task AcceptConnectionsAsync(CancellationToken cancellationToken)
        {
            try
            {
                while (!cancellationToken.IsCancellationRequested)
                {
                    var masterClient = await _proxyListener.AcceptTcpClientAsync().ConfigureAwait(false);
                    _output?.WriteLine($"[LateResponseTcpProxy] Accepted connection from {masterClient.Client.RemoteEndPoint}");

                    _ = Task.Run(() => HandleConnectionAsync(masterClient, cancellationToken), cancellationToken);
                }
            }
            catch (ObjectDisposedException) when (cancellationToken.IsCancellationRequested)
            {
                _output?.WriteLine("[LateResponseTcpProxy] Listener shutting down");
            }
            catch (SocketException se) when (cancellationToken.IsCancellationRequested)
            {
                _output?.WriteLine($"[LateResponseTcpProxy] Listener shutting down (socket exception: {se.SocketErrorCode})");
            }
        }

        private async Task HandleConnectionAsync(TcpClient masterClient, CancellationToken cancellationToken)
        {
            try
            {
                using (masterClient)
                using (var slaveClient = new TcpClient())
                {
                    await slaveClient.ConnectAsync(_slaveEndPoint.Address, _slaveEndPoint.Port).ConfigureAwait(false);
                    _output?.WriteLine($"[LateResponseTcpProxy] Connected to slave at {_slaveEndPoint}");

                    using (var masterStream = masterClient.GetStream())
                    using (var slaveStream = slaveClient.GetStream())
                    {
                        var masterToSlave = Task.Run(() => ForwardMasterToSlaveAsync(masterStream, slaveStream, cancellationToken), cancellationToken);
                        var slaveToMaster = Task.Run(() => ForwardSlaveToMasterWithDelayAsync(slaveStream, masterStream, cancellationToken), cancellationToken);

                        await Task.WhenAny(masterToSlave, slaveToMaster).ConfigureAwait(false);
                    }
                }
            }
            catch (Exception ex) when (cancellationToken.IsCancellationRequested)
            {
                _output?.WriteLine($"[LateResponseTcpProxy] Connection handler shutting down: {ex.GetType().Name}");
            }
            catch (Exception ex)
            {
                _output?.WriteLine($"[LateResponseTcpProxy] Connection handler error: {ex.Message}");
            }
        }

        private async Task ForwardMasterToSlaveAsync(Stream masterStream, Stream slaveStream, CancellationToken cancellationToken)
        {
            var buffer = new byte[1024];
            int requestCount = 0;

            try
            {
                while (!cancellationToken.IsCancellationRequested)
                {
                    int bytesRead = await masterStream.ReadAsync(buffer, 0, buffer.Length, cancellationToken).ConfigureAwait(false);
                    if (bytesRead == 0)
                    {
                        _output?.WriteLine("[LateResponseTcpProxy] Master closed connection");
                        break;
                    }

                    requestCount++;
                    _output?.WriteLine($"[LateResponseTcpProxy] Request #{requestCount}: Received {bytesRead} bytes from master");
                    _output?.WriteLine($"[LateResponseTcpProxy]   Data: {BitConverter.ToString(buffer, 0, bytesRead)}");

                    await slaveStream.WriteAsync(buffer, 0, bytesRead, cancellationToken).ConfigureAwait(false);
                    _output?.WriteLine($"[LateResponseTcpProxy] Request #{requestCount}: Forwarded to slave");
                }
            }
            catch (IOException ex)
            {
                _output?.WriteLine($"[LateResponseTcpProxy] Master->Slave forwarding ended: {ex.Message}");
            }
        }

        private async Task ForwardSlaveToMasterWithDelayAsync(Stream slaveStream, Stream masterStream, CancellationToken cancellationToken)
        {
            var buffer = new byte[1024];
            int responseCount = 0;
            byte[] heldFirstResponse = null;
            int heldFirstResponseLength = 0;

            try
            {
                while (!cancellationToken.IsCancellationRequested)
                {
                    int bytesRead = await slaveStream.ReadAsync(buffer, 0, buffer.Length, cancellationToken).ConfigureAwait(false);
                    if (bytesRead == 0)
                    {
                        _output?.WriteLine("[LateResponseTcpProxy] Slave closed connection");
                        break;
                    }

                    responseCount++;
                    _output?.WriteLine($"[LateResponseTcpProxy] Response #{responseCount}: Received {bytesRead} bytes from slave");
                    _output?.WriteLine($"[LateResponseTcpProxy]   Data: {BitConverter.ToString(buffer, 0, bytesRead)}");

                    if (responseCount == 1)
                    {
                        _output?.WriteLine($"[LateResponseTcpProxy] ** HOLDING first response (will cause timeout) **");
                        heldFirstResponse = new byte[bytesRead];
                        Array.Copy(buffer, heldFirstResponse, bytesRead);
                        heldFirstResponseLength = bytesRead;
                        continue;
                    }
                    else if (responseCount == 2 && heldFirstResponse != null)
                    {
                        _output?.WriteLine($"[LateResponseTcpProxy] ** Second response received - now sending late first response **");
                        await masterStream.WriteAsync(heldFirstResponse, 0, heldFirstResponseLength, cancellationToken).ConfigureAwait(false);
                        _output?.WriteLine($"[LateResponseTcpProxy] ** SENT LATE FIRST RESPONSE ** (with old transaction ID)");
                        _output?.WriteLine($"[LateResponseTcpProxy]   Data: {BitConverter.ToString(heldFirstResponse, 0, heldFirstResponseLength)}");

                        heldFirstResponse = null;

                        _output?.WriteLine($"[LateResponseTcpProxy] Response #{responseCount}: Forwarding to master");
                        await masterStream.WriteAsync(buffer, 0, bytesRead, cancellationToken).ConfigureAwait(false);
                        _output?.WriteLine($"[LateResponseTcpProxy] Response #{responseCount}: Forwarded second response to master");
                    }
                    else
                    {
                        await masterStream.WriteAsync(buffer, 0, bytesRead, cancellationToken).ConfigureAwait(false);
                        _output?.WriteLine($"[LateResponseTcpProxy] Response #{responseCount}: Forwarded to master");
                    }
                }
            }
            catch (IOException ex)
            {
                _output?.WriteLine($"[LateResponseTcpProxy] Slave->Master forwarding ended: {ex.Message}");
            }
        }

        public void Dispose()
        {
            _cancellationTokenSource?.Cancel();
            _proxyListener?.Stop();
            _proxyTask?.Wait(TimeSpan.FromSeconds(2));
            _cancellationTokenSource?.Dispose();
            _output?.WriteLine("[LateResponseTcpProxy] Disposed");
        }
    }
}
