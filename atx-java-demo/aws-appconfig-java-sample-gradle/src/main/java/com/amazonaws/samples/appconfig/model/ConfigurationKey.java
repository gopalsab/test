package com.amazonaws.samples.appconfig.model;

import java.util.Objects;

/**
 * Tuple that serves as the primary key for retrieving configurations from AppConfig.
 *
 * @param application   Name or Id of the Application that the configuration belongs to. Corresponds to the 'application' field on
 *                      {@link software.amazon.awssdk.services.appconfig.model.GetConfigurationRequest}
 * @param environment   Name or Id of the Environment that the configuration belongs to. Corresponds to the 'environment' field on
 *                      {@link software.amazon.awssdk.services.appconfig.model.GetConfigurationRequest}
 * @param configuration Name or Id of the ConfigurationProfile that the configuration is associated with. Corresponds to the 'configuration'
 *                      field on {@link software.amazon.awssdk.services.appconfig.model.GetConfigurationRequest}
 */
public record ConfigurationKey(
    String application,
    String environment,
    String configuration
) {
    /**
     * Compact constructor for validation to ensure non-null values.
     */
    public ConfigurationKey {
        Objects.requireNonNull(application, "Application cannot be null");
        Objects.requireNonNull(environment, "Environment cannot be null");
        Objects.requireNonNull(configuration, "Configuration cannot be null");
    }

    /**
     * Returns the composite key as a string representation.
     * 
     * @return Composite key in format "application::environment::configuration"
     */
    public String compositeKey() {
        return String.join("::", application, environment, configuration);
    }

    /**
     * Returns the composite key as the string representation of this record.
     */
    @Override
    public String toString() {
        return compositeKey();
    }
}
