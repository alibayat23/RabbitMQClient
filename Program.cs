using System;
using System.Text;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using MQTTnet;
using MQTTnet.Client;
using MQTTnet.Protocol; // NEW: Required for MqttQualityOfServiceLevel

class Program
{
    private const bool USE_EMOJIS = true;

    // Emoji constants
    private const string EMOJI_SUCCESS = "✅";
    private const string EMOJI_WARN = "⚠️";
    private const string EMOJI_ERROR = "❌";
    private const string EMOJI_INFO = "ℹ️";
    private const string EMOJI_CONNECT = "🔗";
    private const string EMOJI_DISCONNECT = "🔌";
    private const string EMOJI_RECONNECT = "🔄";
    private const string EMOJI_SUBSCRIBE = "📡";
    private const string EMOJI_MESSAGE = "📨";
    private const string EMOJI_PAYLOAD = "💾";
    private const string EMOJI_SHUTDOWN = "👋";
    private const string EMOJI_RUNNING = "🚀";
    private const string EMOJI_CLOCK = "🕒";
    private const string EMOJI_COMMAND = "⏻";

    // ASCII fallbacks
    private const string ASCII_SUCCESS = "[OK]";
    private const string ASCII_WARN = "[WARN]";
    private const string ASCII_ERROR = "[ERR]";
    private const string ASCII_INFO = "[INFO]";
    private const string ASCII_CONNECT = "[CONN]";
    private const string ASCII_DISCONNECT = "[DISC]";
    private const string ASCII_RECONNECT = "[RECONN]";
    private const string ASCII_SUBSCRIBE = "[SUB]";
    private const string ASCII_MESSAGE = "[MSG]"; // FIXED: Was incorrectly defined in previous version
    private const string ASCII_PAYLOAD = "[DATA]";
    private const string ASCII_SHUTDOWN = "[EXIT]";
    private const string ASCII_RUNNING = "[RUN]";
    private const string ASCII_CLOCK = "[TIME]";
    private const string ASCII_COMMAND = "[CMD]";

    // UTC+03:30 timezone (Iran Standard Time)
    private static readonly TimeZoneInfo _targetTimeZone = TimeZoneInfo.CreateCustomTimeZone(
        id: "UTC+03:30",
        baseUtcOffset: TimeSpan.FromHours(3.5),
        displayName: "UTC+03:30",
        standardDisplayName: "UTC+03:30"
    );

    // Reconnection state management
    private static bool _isReconnecting = false;
    private static readonly object _reconnectLock = new object();
    private static bool _hasSentStartupCommand = false;

    static async Task Main(string[] args)
    {
        Console.OutputEncoding = Encoding.UTF8;
        Console.InputEncoding = Encoding.UTF8;

        using var cts = new CancellationTokenSource();
        Console.CancelKeyPress += (s, e) =>
        {
            e.Cancel = true;
            cts.Cancel();
        };

        var factory = new MqttFactory();
        using var client = factory.CreateMqttClient();

        var options = new MqttClientOptionsBuilder()
            .WithClientId($"sensor-subscriber-{Guid.NewGuid().ToString().Substring(0, 8)}")
            .WithCredentials("admin", "1qaz2wsx")
            .WithWebSocketServer("wss://mqtt-ws.art-collection.top/ws")
            .WithTlsOptions(
                new MqttClientTlsOptionsBuilder()
                    .WithSslProtocols(System.Security.Authentication.SslProtocols.Tls12)
                    .WithIgnoreCertificateChainErrors(true)
                    .WithIgnoreCertificateRevocationErrors(true)
                    .Build()
            )
            .WithCleanSession(true)
            .Build();

        client.ConnectedAsync += async e =>
        {
            lock (_reconnectLock) { _isReconnecting = false; }
            Log(Success("Connected to MQTT broker successfully!"), ConsoleColor.Green);

            var topics = new[] { "SensorData", "Events", "Commands" };

            foreach (var topic in topics)
            {
                var subscribeOptions = new MqttTopicFilterBuilder()
                    .WithTopic(topic)
                    .Build();

                await client.SubscribeAsync(subscribeOptions, cts.Token);
                Log(Subscribe($"Subscribed to topic: {topic}"), ConsoleColor.Cyan);
            }

            // Send startup command only once per app run
            if (!_hasSentStartupCommand)
            {
                _hasSentStartupCommand = true;
                try
                {
                    var startupCommand = new { command = "get_settings" };
                    string commandPayload = JsonSerializer.Serialize(startupCommand);

                    var commandMessage = new MqttApplicationMessageBuilder()
                        .WithTopic("Commands")
                        .WithPayload(commandPayload)
                        .WithQualityOfServiceLevel(MqttQualityOfServiceLevel.AtLeastOnce)
                        .Build();

                    await client.PublishAsync(commandMessage, cts.Token);
                    Log(Command($"Published 'get_settings' to Commands topic"), ConsoleColor.Green);
                }
                catch (Exception ex)
                {
                    LogError("Failed to publish startup command", ex);
                }
            }
        };

        client.DisconnectedAsync += async e =>
        {
            lock (_reconnectLock)
            {
                if (_isReconnecting || cts.Token.IsCancellationRequested) return;
                _isReconnecting = true;
            }

            Log(Warn($"Disconnected from MQTT broker. Reason: {e.Reason}"), ConsoleColor.Yellow);

            try
            {
                await Task.Delay(TimeSpan.FromSeconds(5), cts.Token);
                Log(Warn("Attempting to reconnect..."), ConsoleColor.Yellow);
                await TryConnect(client, options, cts.Token);
            }
            catch (TaskCanceledException)
            {
                lock (_reconnectLock) { _isReconnecting = false; }
            }
        };

        client.ApplicationMessageReceivedAsync += e =>
        {
            try
            {
                string payload = Encoding.UTF8.GetString(e.ApplicationMessage.Payload);
                string topic = e.ApplicationMessage.Topic;
                var utcTimestamp = DateTime.UtcNow;
                var localTimestamp = TimeZoneInfo.ConvertTimeFromUtc(utcTimestamp, _targetTimeZone);

                using var doc = JsonDocument.Parse(payload);
                string formattedJson = JsonSerializer.Serialize(doc, new JsonSerializerOptions { WriteIndented = true });

                // Log with UTC+03:30 timestamp
                Log($"{Clock()} {localTimestamp:yyyy-MM-dd HH:mm:ss.fff} UTC+03:30", ConsoleColor.DarkGray);
                Log(Message($"Topic: {topic}"), ConsoleColor.Blue);
                Log(Payload($"Payload:\n{formattedJson}"), ConsoleColor.Magenta);
                Console.WriteLine(new string('-', 50));
            }
            catch (Exception ex)
            {
                LogError("Error processing message", ex);
            }

            return Task.CompletedTask;
        };

        try
        {
            await TryConnect(client, options, cts.Token);

            Log(Running("MQTT Subscriber is running. Press Ctrl+C to exit."), ConsoleColor.White);
            Console.WriteLine("══════════════════════════════════════════════════");

            await Task.Delay(Timeout.Infinite, cts.Token);
        }
        catch (TaskCanceledException)
        {
            Log(Shutdown("Shutting down gracefully..."), ConsoleColor.Yellow);
        }
        catch (Exception ex)
        {
            LogError("Fatal error occurred", ex);
        }
        finally
        {
            lock (_reconnectLock) { _isReconnecting = false; }
            if (client.IsConnected)
            {
                await client.DisconnectAsync();
            }
        }
    }

    static async Task TryConnect(IMqttClient client, MqttClientOptions options, CancellationToken token)
    {
        if (client.IsConnected)
        {
            Log(Info("Already connected, skipping connection attempt"), ConsoleColor.Green);
            return;
        }

        while (!token.IsCancellationRequested)
        {
            try
            {
                Log(Connect("Connecting to MQTT broker..."), ConsoleColor.Yellow);
                await client.ConnectAsync(options, token);
                return;
            }
            catch (Exception ex)
            {
                if (token.IsCancellationRequested) return;

                LogError("Connection failed", ex);
                Log(Warn("Waiting 5 seconds before retry..."), ConsoleColor.Yellow);

                try
                {
                    await Task.Delay(5000, token);
                }
                catch (TaskCanceledException)
                {
                    return;
                }
            }
        }
    }

    static void LogError(string message, Exception ex)
    {
        Console.ForegroundColor = ConsoleColor.Red;
        Console.WriteLine($"{ErrorIcon} {message}:");
        Console.WriteLine($"   Type: {ex.GetType().Name}");
        Console.WriteLine($"   Message: {ex.Message}");

        if (ex.InnerException != null && ex.InnerException.Message != ex.Message)
        {
            Console.WriteLine($"   Inner: {ex.InnerException.Message}");
        }
        Console.ResetColor();
    }

    static void Log(string message, ConsoleColor color)
    {
        Console.ForegroundColor = color;
        Console.WriteLine(message);
        Console.ResetColor();
    }

    // Icon helper methods
    static string Success(string msg) => $"{(USE_EMOJIS ? EMOJI_SUCCESS : ASCII_SUCCESS)} {msg}";
    static string Warn(string msg) => $"{(USE_EMOJIS ? EMOJI_WARN : ASCII_WARN)} {msg}";
    static string ErrorIcon => USE_EMOJIS ? EMOJI_ERROR : ASCII_ERROR;
    static string Info(string msg) => $"{(USE_EMOJIS ? EMOJI_INFO : ASCII_INFO)} {msg}";
    static string Connect(string msg) => $"{(USE_EMOJIS ? EMOJI_CONNECT : ASCII_CONNECT)} {msg}";
    static string Disconnect(string msg) => $"{(USE_EMOJIS ? EMOJI_DISCONNECT : ASCII_DISCONNECT)} {msg}";
    static string Reconnect(string msg) => $"{(USE_EMOJIS ? EMOJI_RECONNECT : ASCII_RECONNECT)} {msg}";
    static string Subscribe(string msg) => $"{(USE_EMOJIS ? EMOJI_SUBSCRIBE : ASCII_SUBSCRIBE)} {msg}";
    static string Message(string msg) => $"{(USE_EMOJIS ? EMOJI_MESSAGE : ASCII_MESSAGE)} {msg}";
    static string Payload(string msg) => $"{(USE_EMOJIS ? EMOJI_PAYLOAD : ASCII_PAYLOAD)} {msg}";
    static string Shutdown(string msg) => $"{(USE_EMOJIS ? EMOJI_SHUTDOWN : ASCII_SHUTDOWN)} {msg}";
    static string Running(string msg) => $"{(USE_EMOJIS ? EMOJI_RUNNING : ASCII_RUNNING)} {msg}";
    static string Clock() => USE_EMOJIS ? EMOJI_CLOCK : ASCII_CLOCK;
    static string Command(string msg) => $"{(USE_EMOJIS ? EMOJI_COMMAND : ASCII_COMMAND)} {msg}";
}