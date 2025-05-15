ARG ECR_URL=fell-back
ARG BRANCH=latest

FROM ${ECR_URL}/qb-live/base-utilities:${BRANCH}

RUN mkdir /app

COPY ./src /app/src
COPY requirement.txt /app/requirement.txt

WORKDIR /app

RUN pip3 install -r requirement.txt

CMD python3 ./src/oms_service.py
