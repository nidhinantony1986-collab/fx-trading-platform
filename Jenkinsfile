pipeline {
    agent { label 'windows-fx' }

    options {
        skipDefaultCheckout(true)
        disableConcurrentBuilds()
        timeout(time: 20, unit: 'MINUTES')
    }

    stages {
        stage('Download code from Git') {
            steps {
                bat 'if exist fx-producer-rendered.yaml del fx-producer-rendered.yaml'

                script {
                    def revision = checkout scm
                    env.FX_IMAGE_TAG = "build-${env.BUILD_NUMBER}-${revision.GIT_COMMIT.take(7)}"
                }

                bat 'git rev-parse --short HEAD'
            }
        }

        stage('Check local worker') {
            steps {
                bat 'docker info'
                bat 'kubectl --context=docker-desktop wait --for=condition=Ready nodes --all --timeout=60s'
            }
        }

        stage('Build producer image') {
            steps {
                bat 'docker build --platform linux/amd64 -f Dockerfile.producer -t fx-producer:%FX_IMAGE_TAG% .'

                bat 'docker run --rm fx-producer:%FX_IMAGE_TAG% python -c "import confluent_kafka, requests"'

                bat 'docker run --rm fx-producer:%FX_IMAGE_TAG% python -m py_compile /app/Quote_System.py'
            }
        }

        stage('Load image into Kubernetes node') {
            steps {
                bat 'docker image save --platform linux/amd64 --output fx-producer-%FX_IMAGE_TAG%.tar fx-producer:%FX_IMAGE_TAG%'

                bat 'docker cp fx-producer-%FX_IMAGE_TAG%.tar desktop-control-plane:/fx-producer-%FX_IMAGE_TAG%.tar'

                bat 'docker exec desktop-control-plane ctr --namespace=k8s.io images import --local --platform linux/amd64 --digests /fx-producer-%FX_IMAGE_TAG%.tar'

                bat 'docker exec desktop-control-plane rm -f /fx-producer-%FX_IMAGE_TAG%.tar'
            }
        }

        stage('Run producer in Kubernetes') {
            steps {
                powershell '''
                    $ErrorActionPreference = 'Stop'

                    $template = Get-Content './deploy/manual/producer-job.yaml' -Raw

                    if (-not $template.Contains('name: fx-producer-__IMAGE_TAG__') -or
                        -not $template.Contains('image: fx-producer:__IMAGE_TAG__')) {
                        throw 'The manifest must contain the image and Job-name placeholders.'
                    }

                    $rendered = $template.Replace('__IMAGE_TAG__', $env:FX_IMAGE_TAG)

                    $path = Join-Path (Get-Location).Path 'fx-producer-rendered.yaml'

                    [System.IO.File]::WriteAllText(
                        $path,
                        $rendered,
                        [System.Text.UTF8Encoding]::new($false)
                    )
                '''

                bat 'kubectl --context=docker-desktop apply --dry-run=server -f fx-producer-rendered.yaml'

                bat 'kubectl --context=docker-desktop create -f fx-producer-rendered.yaml'

                bat 'kubectl --context=docker-desktop -n fx-demo wait --for=condition=complete job/fx-producer-%FX_IMAGE_TAG% --timeout=180s'
            }

            post {
                failure {
                    bat returnStatus: true, script: 'kubectl --context=docker-desktop -n fx-demo logs job/fx-producer-%FX_IMAGE_TAG%'
                }
            }
        }

        stage('Check producer delivery result') {
            steps {
                powershell '''
                    $ErrorActionPreference = 'Stop'

                    $lines = & kubectl --context=docker-desktop -n fx-demo logs "job/fx-producer-$env:FX_IMAGE_TAG"

                    if ($LASTEXITCODE -ne 0) {
                        throw 'Could not read producer logs.'
                    }

                    $text = $lines -join "`n"
                    Write-Output $text

                    if ($text -notmatch 'Producer finished successfully|FX_PRODUCER_RESULT ') {
                        throw 'Producer did not report successful delivery; check its final flush/error checks.'
                    }
                '''
            }
        }
    }

    post {
        always {
            archiveArtifacts artifacts: 'fx-producer-rendered.yaml',
                             allowEmptyArchive: true

            script {
                if (env.FX_IMAGE_TAG) {
                    bat returnStatus: true, script: 'if exist fx-producer-%FX_IMAGE_TAG%.tar del fx-producer-%FX_IMAGE_TAG%.tar'
                }
            }
        }
    }
}