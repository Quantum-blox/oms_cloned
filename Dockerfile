FROM qb-base-utilities:latest

RUN mkdir /app

COPY ./src /app/src
COPY requirement.txt /app/requirement.txt

WORKDIR /app

RUN pip3 install -r requirement.txt

ENV VISEN_DATABASE_USERNAME=algo_dev
ENV VISEN_DATABASE_PASSWORD=Alg554OOP4ssedf
ENV VISEN_DATABASE_HOST=algoapp.visenai.io
ENV VISEN_DATABASE_NAME=algo_dev_db
ENV VISEN_DATABASE_PORT=5432

ENV KAFKA_URL=localhost:9092

CMD python3 ./src/oms_service.py
