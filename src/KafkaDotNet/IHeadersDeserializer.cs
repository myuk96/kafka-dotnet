namespace KafkaDotNet;

public interface IHeadersDeserializer
{
    Dictionary<string, object> Deserialize(Dictionary<string, byte[]> headers);
}