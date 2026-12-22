namespace KafkaApp.Configuration;

public sealed class KafkaOptions
{
    public string BootstrapServers { get; init; } = string.Empty;
    public string CertificatesPath { get; init; } = string.Empty;
    public string CaLocation => Path.Combine(CertificatesPath, "ca.cer");
    public string ProducerKeystore => Path.Combine(CertificatesPath, "producer", "keystore.pfx");
    public string ConsumerKeystore => Path.Combine(CertificatesPath, "consumer", "keystore.pfx");
    public string? ProducerPassword { get; private set; }
    public string? ConsumerPassword { get; private set; }

    public void LoadCredentials(bool producersEnabled, bool consumersEnabled)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(BootstrapServers);
        ArgumentException.ThrowIfNullOrWhiteSpace(CertificatesPath);
        VerifyFile(CaLocation);
        if (producersEnabled)
            ProducerPassword = ReadPassword(ProducerKeystore);
        if (consumersEnabled)
            ConsumerPassword = ReadPassword(ConsumerKeystore);
    }

    private string ReadPassword(string keystore)
    {
        VerifyFile(keystore);
        var path = Path.Join(CertificatesPath, "password");
        var password = File.ReadAllText(path).TrimEnd('\r', '\n');
        if (string.IsNullOrWhiteSpace(password))
            throw new InvalidDataException($"Empty password file: {path}");
        return password;
    }

    private static void VerifyFile(string path)
    {
        using var file = File.OpenRead(path);
        if (file.Length == 0)
            throw new InvalidDataException($"Empty certificate file: {path}");
    }
}

public class KafkaEntityOptions
{
    public string Name { get; init; } = string.Empty;
    public string Topic { get; init; } = string.Empty;
    public bool Enabled { get; init; } = true;
}

public sealed class ProducerOptions: KafkaEntityOptions
{
    public int SendIntervalMs { get; init; } = 1000;
    // all/leader/none (регистронезависимо, допускаются -1/1/0). Дефолт all — At Least Once.
    public string Acks { get; set; } = "all";
    public int MessageSendMaxRetries { get; init; } = 3;
    public bool EnableIdempotence { get; set; }
    public SerializationFormat SerializationFormat { get; set; } = SerializationFormat.Json;
}

public sealed class ConsumerOptions: KafkaEntityOptions
{
    public string GroupId { get; set; } = string.Empty;
    public string AutoOffsetReset { get; set; } = "Earliest";
    public CommitMode CommitMode { get; set; } = CommitMode.Manual;
    public int? FetchMinBytes { get; init; }
    public int? FetchMaxBytes { get; init; }
    public int? FetchWaitMaxMs { get; init; }

    public int BatchSize { get; init; } = 10;
    public int BatchTimeoutMs { get; init; } = 5000;
    public ReadMode ReadMode { get; set; } = ReadMode.Batch;
    public SerializationFormat SerializationFormat { get; set; } = SerializationFormat.Json;
}

public enum CommitMode
{
    Manual,
    Auto
}

public enum ReadMode
{
    Single,
    Batch
}

public enum SerializationFormat
{
    Json,
    Protobuf
}
