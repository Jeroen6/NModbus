using System;
using System.Net;
using System.Net.Sockets;
using System.Threading;
using System.Threading.Tasks;
using Xunit.Abstractions;

namespace NModbus.IntegrationTests.IPTransportTestProxies
{
    /// <summary>
    /// UDP proxy that can simulate packet loss between master and slave.
    /// </summary>
    internal sealed class LossyUdpProxy : IDisposable
    {
        private readonly UdpClient _proxyClient;
        private readonly IPEndPoint _slaveEndPoint;
        private readonly int _proxyPort;
        private readonly ITestOutputHelper _output;
        private int _dropNextPacketFromSlave = 1;
        private CancellationTokenSource _cancellationTokenSource;
        private Task _proxyTask;

        public LossyUdpProxy(int proxyPort, IPEndPoint slaveEndPoint, ITestOutputHelper output = null)
        {
            _proxyPort = proxyPort;
            _slaveEndPoint = slaveEndPoint;
            _output = output;
            _proxyClient = new UdpClient(proxyPort);
            _output?.WriteLine($"[Proxy] Started on port {proxyPort}, forwarding to {slaveEndPoint}");
        }

        public IPEndPoint ProxyEndPoint => new IPEndPoint(IPAddress.Loopback, _proxyPort);

        public void Start()
        {
            _cancellationTokenSource = new CancellationTokenSource();
            _proxyTask = Task.Run(() => ProxyLoopAsync(_cancellationTokenSource.Token));
        }

        private async Task ProxyLoopAsync(CancellationToken cancellationToken)
        {
            try
            {
                while (!cancellationToken.IsCancellationRequested)
                {
                    // Receive from master
                    UdpReceiveResult masterRequest = await _proxyClient.ReceiveAsync().ConfigureAwait(false);
                    IPEndPoint masterEndPoint = masterRequest.RemoteEndPoint;
                    byte[] requestData = masterRequest.Buffer;

                    _output?.WriteLine($"[Proxy] Received {requestData.Length} bytes from master {masterEndPoint}");
                    _output?.WriteLine($"[Proxy]   Data: {BitConverter.ToString(requestData)}");

                    // Forward to slave
                    await _proxyClient.SendAsync(requestData, requestData.Length, _slaveEndPoint).ConfigureAwait(false);
                    _output?.WriteLine($"[Proxy] Forwarded request to slave {_slaveEndPoint}");

                    // Receive response from slave
                    UdpReceiveResult slaveResponse = await _proxyClient.ReceiveAsync().ConfigureAwait(false);
                    byte[] responseData = slaveResponse.Buffer;

                    _output?.WriteLine($"[Proxy] Received {responseData.Length} bytes from slave {slaveResponse.RemoteEndPoint}");
                    _output?.WriteLine($"[Proxy]   Data: {BitConverter.ToString(responseData)}");

                    // Simulate packet loss: drop first response from slave
                    if (Interlocked.CompareExchange(ref _dropNextPacketFromSlave, 0, 1) == 1)
                    {
                        _output?.WriteLine($"[Proxy] ** DROPPING PACKET ** (simulated packet loss)");
                        // Packet lost - don't forward to master
                        continue;
                    }

                    // Forward response to master
                    await _proxyClient.SendAsync(responseData, responseData.Length, masterEndPoint).ConfigureAwait(false);
                    _output?.WriteLine($"[Proxy] Forwarded response to master {masterEndPoint}");
                }
            }
            catch (ObjectDisposedException) when (cancellationToken.IsCancellationRequested)
            {
                _output?.WriteLine("[Proxy] Shutting down (disposed)");
            }
            catch (SocketException se) when (cancellationToken.IsCancellationRequested)
            {
                _output?.WriteLine($"[Proxy] Shutting down (socket exception: {se.SocketErrorCode})");
            }
        }

        public void Dispose()
        {
            _cancellationTokenSource?.Cancel();
            _proxyTask?.Wait(TimeSpan.FromSeconds(1));
            _proxyClient?.Dispose();
            _cancellationTokenSource?.Dispose();
        }
    }
}
