using System.Net;
using System.Net.Sockets;
using System.Threading.Tasks;
using NModbus;
using NModbus.Data;
using NModbus.Device;
using NModbus.IntegrationTests.IPTransportTestProxies;
using Xunit;

namespace Modbus.IntegrationTests
{
    public class TcpTests : IntegrationTestBase
    {
        private const int ProxyPort = 50503;

        protected override Task<IModbusMaster> CreateMasterAsync()
        {
            var client = new TcpClient();

            client.Connect(new IPEndPoint(IPAddress.Loopback, ModbusIPPorts.Insecure));

            var master = Factory.CreateMaster(client);

            return Task.FromResult(master);
        }

        [Fact]
        public async Task ReadRegisters_HandlesLateResponseAfterRetry()
        {
            using (var proxy = new LateResponseTcpProxy(ProxyPort, new IPEndPoint(IPAddress.Loopback, ModbusIPPorts.Insecure)))
            {
                proxy.Start();

                await TestAsync(CreateMasterWithProxyAsync, c =>
                {
                    c.Master.Transport.ReadTimeout = 100;
                    c.Master.Transport.WaitToRetryMilliseconds = 10;
                    c.Master.Transport.Retries = 1;

                    // This test will validate out-of-order transcation responses are handled correctly.
                    // A read timeout can cause a new retry to be sent, which will invalidate the previous request.
                    // If the previous request is then received after the retry, it will be considered an out-of-order response.
                    c.Master.Transport.RetryOnOldResponseThreshold = 3;

                    var values = new ushort[] { 42, 55, 1000 };
                    var dataStore = new DefaultSlaveDataStore();
                    dataStore.HoldingRegisters.WritePoints(0, values);

                    c.SlaveNetwork.AddSlave(Factory.CreateSlave(1, dataStore));

                    var registers = c.Master.ReadHoldingRegisters(1, 0, (ushort)values.Length);

                    Assert.Equal(values, registers);

                    return Task.CompletedTask;
                });
            }
        }

        protected override Task<IModbusSlaveNetwork> CreateSlaveNetworkAsync()
        {
            var listener = new TcpListener(IPAddress.Loopback, ModbusIPPorts.Insecure);

            var slaveNetwork = new ModbusTcpSlaveNetwork(listener, Factory, Factory.Logger);

            return Task.FromResult<IModbusSlaveNetwork>(slaveNetwork);
        }

        private Task<IModbusMaster> CreateMasterWithProxyAsync()
        {
            var client = new TcpClient();
            client.Connect(new IPEndPoint(IPAddress.Loopback, ProxyPort));

            var master = Factory.CreateMaster(client);

            return Task.FromResult(master);
        }
    }
}