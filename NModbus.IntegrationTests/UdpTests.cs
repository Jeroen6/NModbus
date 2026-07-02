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
    public class UdpTests : IntegrationTestBase
    {
        private const int ProxyPort = 50502;

        protected override Task<IModbusMaster> CreateMasterAsync()
        {
            var client = new UdpClient();

            client.Connect(new IPEndPoint(IPAddress.Loopback, ModbusIPPorts.Insecure));

            var master = Factory.CreateMaster(client);

            return Task.FromResult(master);
        }

        [Fact]
        public async Task ReadRegisters_RetriesAfterPacketLoss()
        {
            using (var proxy = new LossyUdpProxy(ProxyPort, new IPEndPoint(IPAddress.Loopback, ModbusIPPorts.Insecure)))
            {
                proxy.Start();

                await TestAsync(CreateMasterWithProxyAsync, c =>
                {
                    c.Master.Transport.ReadTimeout = 100;
                    c.Master.Transport.WaitToRetryMilliseconds = 10;
                    c.Master.Transport.Retries = 1;
                    c.Master.Transport.RetryOnOldResponseThreshold = 0;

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

        [Fact]
        public async Task ReadRegisters_HandlesOutOfOrderResponses()
        {
            using (var proxy = new LateResponseUdpProxy(ProxyPort, new IPEndPoint(IPAddress.Loopback, ModbusIPPorts.Insecure)))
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
                    // This is expecially important for UDP, where packet order is not guaranteed.
                    c.Master.Transport.RetryOnOldResponseThreshold = 3;

                    var dataStore = new DefaultSlaveDataStore();
                    dataStore.HoldingRegisters.WritePoints(0, new ushort[] { 100 });
                    dataStore.HoldingRegisters.WritePoints(10, new ushort[] { 200 });

                    c.SlaveNetwork.AddSlave(Factory.CreateSlave(1, dataStore));

                    var firstRead = c.Master.ReadHoldingRegisters(1, 0, 1);
                    var secondRead = c.Master.ReadHoldingRegisters(1, 10, 1);

                    Assert.Equal(100, firstRead[0]);
                    Assert.Equal(200, secondRead[0]);

                    return Task.CompletedTask;
                });
            }
        }

        protected override Task<IModbusSlaveNetwork> CreateSlaveNetworkAsync()
        {
            var client = new UdpClient(ModbusIPPorts.Insecure);

            var slaveNetwork = new ModbusUdpSlaveNetwork(client, Factory, Factory.Logger);

            return Task.FromResult<IModbusSlaveNetwork>(slaveNetwork);
        }

        private Task<IModbusMaster> CreateMasterWithProxyAsync()
        {
            var client = new UdpClient();
            client.Connect(new IPEndPoint(IPAddress.Loopback, ProxyPort));

            var master = Factory.CreateMaster(client);

            return Task.FromResult(master);
        }
    }
}
