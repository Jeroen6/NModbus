using System;
using System;
using System.Net;
using System.Net.Sockets;
using System.Threading;
using System.Threading.Tasks;
using Xunit.Abstractions;

namespace Modbus.IntegrationTests
{
    /// <summary>
    /// UDP proxy that holds the first response and delivers it late, creating the production edge case:
    /// Request(1) -> [hold Response(1)] -> Request(2) -> [send late Response(1)] -> Response(2)
    /// This tests whether the master correctly discards the old Response(1) and waits for Response(2).
    /// </summary>
    internal sealed class LateResponseUdpProxy : IDisposable
    {
        private readonly UdpClient _proxyClient;
        private readonly IPEndPoint _slaveEndPoint;
        private readonly int _proxyPort;
        private readonly ITestOutputHelper _output;
        private int _isFirstRequest = 1;
        private byte[] _heldFirstResponse;
        private IPEndPoint _masterEndPoint;
        private CancellationTokenSource _cancellationTokenSource;
        private Task _proxyTask;

        public LateResponseUdpProxy(int proxyPort, IPEndPoint slaveEndPoint, ITestOutputHelper output = null)
        {
            _proxyPort = proxyPort;
            _slaveEndPoint = slaveEndPoint;
            _output = output;
            _proxyClient = new UdpClient(proxyPort);
            _output?.WriteLine($"[LateResponseProxy] Started on port {proxyPort}, forwarding to {slaveEndPoint}");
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
                    UdpReceiveResult masterRequest = await _proxyClient.ReceiveAsync().ConfigureAwait(false);
                    _masterEndPoint = masterRequest.RemoteEndPoint;
                    byte[] requestData = masterRequest.Buffer;

                    _output?.WriteLine($"[LateResponseProxy] Received {requestData.Length} bytes from master {_masterEndPoint}");
                    _output?.WriteLine($"[LateResponseProxy]   Data: {BitConverter.ToString(requestData)}");

                    if (Interlocked.CompareExchange(ref _isFirstRequest, 0, 1) == 1)
                    {
                        _output?.WriteLine($"[LateResponseProxy] ** First request detected **");

                        await _proxyClient.SendAsync(requestData, requestData.Length, _slaveEndPoint).ConfigureAwait(false);
                        _output?.WriteLine($"[LateResponseProxy] Forwarded first request to slave {_slaveEndPoint}");

                        UdpReceiveResult slaveResponse = await _proxyClient.ReceiveAsync().ConfigureAwait(false);
                        byte[] responseData = slaveResponse.Buffer;

                        _output?.WriteLine($"[LateResponseProxy] Received first response ({responseData.Length} bytes) from slave");
                        _output?.WriteLine($"[LateResponseProxy]   Data: {BitConverter.ToString(responseData)}");
                        _output?.WriteLine($"[LateResponseProxy] ** HOLDING first response (not forwarding) **");

                        _heldFirstResponse = responseData;
                        continue;
                    }
                    else if (_heldFirstResponse != null)
                    {
                        _output?.WriteLine($"[LateResponseProxy] ** Second request detected - now sending late first response **");

                        await _proxyClient.SendAsync(_heldFirstResponse, _heldFirstResponse.Length, _masterEndPoint).ConfigureAwait(false);
                        _output?.WriteLine($"[LateResponseProxy] ** SENT LATE FIRST RESPONSE ** (with old transaction ID)");
                        _output?.WriteLine($"[LateResponseProxy]   Data: {BitConverter.ToString(_heldFirstResponse)}");

                        _heldFirstResponse = null;

                        _output?.WriteLine($"[LateResponseProxy] Now forwarding second request to slave {_slaveEndPoint}");
                        await _proxyClient.SendAsync(requestData, requestData.Length, _slaveEndPoint).ConfigureAwait(false);

                        UdpReceiveResult slaveResponse = await _proxyClient.ReceiveAsync().ConfigureAwait(false);
                        byte[] responseData = slaveResponse.Buffer;

                        _output?.WriteLine($"[LateResponseProxy] Received second response ({responseData.Length} bytes) from slave");
                        _output?.WriteLine($"[LateResponseProxy]   Data: {BitConverter.ToString(responseData)}");

                        await _proxyClient.SendAsync(responseData, responseData.Length, _masterEndPoint).ConfigureAwait(false);
                        _output?.WriteLine($"[LateResponseProxy] Forwarded second response to master");
                    }
                    else
                    {
                        _output?.WriteLine($"[LateResponseProxy] Forwarding request to slave {_slaveEndPoint}");
                        await _proxyClient.SendAsync(requestData, requestData.Length, _slaveEndPoint).ConfigureAwait(false);

                        UdpReceiveResult slaveResponse = await _proxyClient.ReceiveAsync().ConfigureAwait(false);
                        byte[] responseData = slaveResponse.Buffer;

                        _output?.WriteLine($"[LateResponseProxy] Received response ({responseData.Length} bytes) from slave");
                        _output?.WriteLine($"[LateResponseProxy]   Data: {BitConverter.ToString(responseData)}");

                        await _proxyClient.SendAsync(responseData, responseData.Length, _masterEndPoint).ConfigureAwait(false);
                        _output?.WriteLine($"[LateResponseProxy] Forwarded response to master");
                    }
                }
            }
            catch (ObjectDisposedException) when (cancellationToken.IsCancellationRequested)
            {
                _output?.WriteLine("[LateResponseProxy] Shutting down (disposed)");
            }
            catch (SocketException se) when (cancellationToken.IsCancellationRequested)
            {
                _output?.WriteLine($"[LateResponseProxy] Shutting down (socket exception: {se.SocketErrorCode})");
            }
        }

        public void Dispose()
        {
            _cancellationTokenSource?.Cancel();
            _proxyTask?.Wait(TimeSpan.FromSeconds(2));
            _proxyClient?.Dispose();
            _cancellationTokenSource?.Dispose();
        }
    }
}
