FROM jenkins/jenkins:lts-jdk21
USER root
RUN apt-get update && apt-get install -y --no-install-recommends maven unzip && rm -rf /var/lib/apt/lists/* \
    && curl -fsSLo /tmp/terraform.zip https://releases.hashicorp.com/terraform/1.17.1/terraform_1.17.1_linux_amd64.zip \
    && unzip -q /tmp/terraform.zip -d /usr/local/bin && rm /tmp/terraform.zip
USER jenkins
RUN jenkins-plugin-cli --plugins workflow-aggregator git junit configuration-as-code job-dsl
ENV JAVA_OPTS="-Djenkins.install.runSetupWizard=false -Dhudson.plugins.git.GitSCM.ALLOW_LOCAL_CHECKOUT=true" \
    CASC_JENKINS_CONFIG=/usr/share/jenkins/jenkins.yaml
COPY jenkins.yaml /usr/share/jenkins/jenkins.yaml
