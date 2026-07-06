FROM quay.io/debezium/connect:3.4.3.Final

USER root

RUN mkdir -p /kafka/connect/apicurio-converter && \
    curl -fSL "https://repo1.maven.org/maven2/io/apicurio/apicurio-registry-distro-connect-converter/2.1.5.Final/apicurio-registry-distro-connect-converter-2.1.5.Final.tar.gz" \
    -o /tmp/apicurio-converter.tar.gz && \
    tar -xzf /tmp/apicurio-converter.tar.gz -C /kafka/connect/apicurio-converter && \
    rm /tmp/apicurio-converter.tar.gz

USER 1001
