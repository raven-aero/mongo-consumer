using Microsoft.Extensions.Options;
using MongoConsumer.Configuration;
using MongoConsumer.Services;
using static MongoConsumer.Constants.Constants;

var builder = Host.CreateApplicationBuilder(args);

builder.Services.AddOptions<KafkaOptions>()
    .BindConfiguration(KafkaOptions.SectionName)
    .Validate(options => options.IsComplete(), SettingsMessages.KafkaSettingsMissing);
builder.Services.AddOptions<MongoOptions>()
    .BindConfiguration(MongoOptions.SectionName)
    .Validate(options => options.IsComplete(), SettingsMessages.MongoSettingsMissing);
builder.Services.AddSingleton<ConnectionCheck>();
builder.Services.AddSingleton<PacketStore>();
builder.Services.AddHostedService<PacketConsumer>();

using var host = builder.Build();
var logger = host.Services.GetRequiredService<ILogger<Program>>();

try
{
    var connectionCheck = host.Services.GetRequiredService<ConnectionCheck>();
    if (!await connectionCheck.RunAsync())
        return ExitCodes.StartupFailed;
}
catch (OptionsValidationException e)
{
    logger.LogCritical(SettingsMessages.InvalidSettings, e.Message);
    return ExitCodes.StartupFailed;
}

await host.RunAsync();
return ExitCodes.Success;
