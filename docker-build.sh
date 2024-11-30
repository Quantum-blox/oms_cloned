aws ecr get-login-password --region ap-south-1 | docker login --username AWS --password-stdin 633903123465.dkr.ecr.ap-south-1.amazonaws.com

docker build -t trade-manager .

docker tag trade-manager:latest 633903123465.dkr.ecr.ap-south-1.amazonaws.com/trade-manager:1.0

docker push 633903123465.dkr.ecr.ap-south-1.amazonaws.com/trade-manager:1.0
