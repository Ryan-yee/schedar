using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;

namespace Schedar.Sdk;

/// <summary>Dependency injection helpers for hosting a <see cref="SchedarWorker"/>.</summary>
public static class ServiceCollectionExtensions
{
    public static IServiceCollection AddSchedarWorker(
        this IServiceCollection services,
        Action<SchedarWorkerOptions> configure,
        Action<SchedarWorker>? configureHandlers = null)
    {
        var options = new SchedarWorkerOptions();
        configure(options);
        options.Validate();

        var worker = new SchedarWorker(options);
        configureHandlers?.Invoke(worker);

        services.AddSingleton(options);
        services.AddSingleton(worker);
        services.AddSingleton<IHostedService>(sp => sp.GetRequiredService<SchedarWorker>());
        return services;
    }
}
