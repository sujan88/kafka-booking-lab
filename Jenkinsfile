pipeline {
    agent { label 'mac-docker' }

    stages {
        stage('Checkout') {
    steps {
        git branch: 'feature/docker-jenkins-lab',
            url: 'https://github.com/sujan88/kafka-booking-lab.git'
    }
}
        stage('Check tools') {
            steps {
                sh '''
                    set -eu

                    echo "Agent workspace:"
                    pwd

                    export JAVA_HOME=$(/usr/libexec/java_home -v 17)
                    export PATH="$JAVA_HOME/bin:/opt/homebrew/bin:/usr/local/bin:$PATH"

                    java -version
                    mvn -version
                    git --version
                    docker version
                '''
            }
        }
        stage('Maven tests') {
    steps {
        sh '''
            set -eu
            export JAVA_HOME=$(/usr/libexec/java_home -v 17)
            export PATH="$JAVA_HOME/bin:/opt/homebrew/bin:/usr/local/bin:$PATH"

            mvn -B clean test
        '''
    }
    post {
        always {
            junit 'target/surefire-reports/TEST-*.xml'
        }
    }
}
        stage('Docker build') {
    steps {
        sh '''
            set -eu
            export PATH="/opt/homebrew/bin:/usr/local/bin:$PATH"

            IMAGE_TAG=$(git rev-parse --short=12 HEAD)

            docker build \
              -t "kafka-booking-lab:$IMAGE_TAG" \
              .

            docker image inspect \
              "kafka-booking-lab:$IMAGE_TAG" \
              --format 'Built image: {{.Id}}'
        '''
    }
}
        stage('Security scan') {
    steps {
        sh '''
            set -eu
            export PATH="/opt/homebrew/bin:/usr/local/bin:$PATH"

            IMAGE_TAG=$(git rev-parse --short=12 HEAD)
            mkdir -p reports

            docker scout cves \
              --only-severity critical,high \
              "local://kafka-booking-lab:$IMAGE_TAG" \
              > reports/image-scan.txt

            cat reports/image-scan.txt
        '''
    }
    post {
        always {
            archiveArtifacts artifacts: 'reports/image-scan.txt',
                             allowEmptyArchive: true
        }
    }
}
    }
}