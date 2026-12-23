// Builds, checks and deploys the gateway. CI runs this file on a real Jenkins (see deploy/jenkins).
pipeline {
    agent any

    options {
        timeout(time: 30, unit: 'MINUTES')
        disableConcurrentBuilds()
        buildDiscarder(logRotator(numToKeepStr: '20'))
    }

    parameters {
        booleanParam(name: 'DEPLOY', defaultValue: false, description: 'Roll the image out to the cluster')
        string(name: 'REGISTRY', defaultValue: 'us-central1-docker.pkg.dev/demo/weighbridge', description: 'Where images go')
    }

    environment {
        IMAGE = "${params.REGISTRY}/gateway:${env.GIT_COMMIT?.take(12) ?: env.BUILD_NUMBER}"
    }

    stages {
        stage('Test') {
            parallel {
                stage('Gateway') {
                    steps {
                        dir('gateway') { sh 'mvn -B -ntp test' }
                    }
                    post {
                        always { junit 'gateway/target/surefire-reports/*.xml' }
                    }
                }
                stage('Infrastructure') {
                    steps {
                        dir('infra/terraform') {
                            sh 'terraform fmt -check -recursive'
                            sh 'terraform init -backend=false -input=false'
                            sh 'terraform validate'
                            sh 'terraform test'
                        }
                    }
                }
            }
        }
        stage('Package') {
            steps {
                dir('gateway') { sh 'mvn -B -ntp package -DskipTests' }
                archiveArtifacts artifacts: 'gateway/target/gateway.jar', fingerprint: true
            }
        }
        stage('Deploy') {
            when {
                expression { params.DEPLOY }
            }
            steps {
                sh 'docker build -t "$IMAGE" gateway && docker push "$IMAGE"'
                dir('deploy/k8s/base') {
                    sh 'kustomize edit set image gateway="$IMAGE" && kubectl apply -k .'
                    sh 'kubectl -n weighbridge rollout status deployment/gateway --timeout=5m'
                }
            }
            post {
                failure { sh 'kubectl -n weighbridge rollout undo deployment/gateway' }
            }
        }
    }
}
