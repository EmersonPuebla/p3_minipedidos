# Crear EC2 desde la terminal AWS CLI (copiar y pegar)

> Crea una **t3.large Ubuntu 24.04**, Security Group, key pair y ejecuta el
> `user-data` que levanta el clúster Kafka + RabbitMQ + panel MiniPedidos.
> Tiempo estimado: 12–20 min (incluye pull de imágenes y compilación).

## 0. Requisitos

```bash
aws --version
aws sts get-caller-identity
aws configure get region
```

Si no tienes región configurada:

```bash
export AWS_DEFAULT_REGION=us-east-1
```

Permisos IAM necesarios: `ec2:RunInstances`, `ec2:CreateSecurityGroup`,
`ec2:AuthorizeSecurityGroupIngress`, `ec2:CreateKeyPair`, `ec2:Describe*`,
`ec2:TerminateInstances`, `ec2:DeleteSecurityGroup`, `ec2:DeleteKeyPair`.

## 1. Clonar el repo y entrar a la raíz

```bash
git clone https://github.com/EmersonPuebla/p3_minipedidos.git
cd p3_minipedidos
```

## 2. Variables y AMI Ubuntu 24.04

```bash
export AWS_REGION="$(aws configure get region || echo us-east-1)"
export AWS_DEFAULT_REGION="$AWS_REGION"

AMI_ID=$(aws ec2 describe-images \
  --owners 099720109477 \
  --filters \
    "Name=name,Values=ubuntu/images/hvm-ssd-gp3/ubuntu-noble-24.04-amd64-server-*" \
    "Name=state,Values=available" \
  --query 'sort_by(Images,&CreationDate)[-1].ImageId' \
  --output text)

ROOT_DEVICE=$(aws ec2 describe-images \
  --image-ids "$AMI_ID" \
  --query 'Images[0].RootDeviceName' \
  --output text)

echo "AMI: $AMI_ID | Root device: $ROOT_DEVICE"
```

## 3. VPC y subred por defecto

```bash
VPC_ID=$(aws ec2 describe-vpcs \
  --filters Name=is-default,Values=true \
  --query 'Vpcs[0].VpcId' --output text)

SUBNET_ID=$(aws ec2 describe-subnets \
  --filters Name=vpc-id,Values="$VPC_ID" Name=default-for-az,Values=true \
  --query 'Subnets[0].SubnetId' --output text)

echo "VPC: $VPC_ID | Subnet: $SUBNET_ID"
```

Si `VPC_ID` sale `None`, usa una VPC/subred existente:

```bash
export VPC_ID=vpc-xxxxxxxx
export SUBNET_ID=subnet-xxxxxxxx
```

## 4. Key pair y Security Group

```bash
MY_IP=$(curl -s https://checkip.amazonaws.com | tr -d '\n')
KEY_NAME="minipedidos-p3-key-$(date +%s)"
KEY_FILE="${KEY_NAME}.pem"

aws ec2 create-key-pair \
  --key-name "$KEY_NAME" \
  --query 'KeyMaterial' \
  --output text > "$KEY_FILE"

chmod 400 "$KEY_FILE"

SG_NAME="minipedidos-p3-sg-$(date +%s)"
SG_ID=$(aws ec2 create-security-group \
  --group-name "$SG_NAME" \
  --description "MiniPedidos P3 - panel y Kafka UI" \
  --vpc-id "$VPC_ID" \
  --query GroupId --output text)

# SSH solo desde tu IP
aws ec2 authorize-security-group-ingress \
  --group-id "$SG_ID" --protocol tcp --port 22 --cidr "${MY_IP}/32"

# Panel, Kafka UI y RabbitMQ para la demo
aws ec2 authorize-security-group-ingress \
  --group-id "$SG_ID" --protocol tcp --port 8080 --cidr 0.0.0.0/0
aws ec2 authorize-security-group-ingress \
  --group-id "$SG_ID" --protocol tcp --port 8081 --cidr 0.0.0.0/0
aws ec2 authorize-security-group-ingress \
  --group-id "$SG_ID" --protocol tcp --port 15672 --cidr 0.0.0.0/0

echo "Key: $KEY_FILE | SG: $SG_ID"
```

> Si el profe no necesita entrar, cambia `0.0.0.0/0` por `${MY_IP}/32` en los
> puertos 8080, 8081 y 15672.

## 5. Crear la instancia con user-data

```bash
INSTANCE_ID=$(aws ec2 run-instances \
  --image-id "$AMI_ID" \
  --instance-type t3.large \
  --key-name "$KEY_NAME" \
  --network-interfaces "AssociatePublicIpAddress=true,DeviceIndex=0,SubnetId=${SUBNET_ID},Groups=[${SG_ID}]" \
  --block-device-mappings "[{\"DeviceName\":\"${ROOT_DEVICE}\",\"Ebs\":{\"VolumeSize\":30,\"VolumeType\":\"gp3\",\"DeleteOnTermination\":true}}]" \
  --user-data file://deploy/ec2-user-data.sh \
  --tag-specifications 'ResourceType=instance,Tags=[{Key=Name,Value=minipedidos-p3}]' \
  --query 'Instances[0].InstanceId' \
  --output text)

echo "Instance: $INSTANCE_ID"
```

Esperar a que esté lista:

```bash
aws ec2 wait instance-running --instance-ids "$INSTANCE_ID"
aws ec2 wait instance-status-ok --instance-ids "$INSTANCE_ID"

PUBLIC_IP=$(aws ec2 describe-instances \
  --instance-ids "$INSTANCE_ID" \
  --query 'Reservations[0].Instances[0].PublicIpAddress' \
  --output text)

echo "IP pública: $PUBLIC_IP"
```

## 6. Conectarse y ver el avance

```bash
ssh -i "$KEY_FILE" ubuntu@"$PUBLIC_IP"
```

Dentro de la EC2:

```bash
sudo tail -f /var/log/cloud-init-output.log
```

El script:

1. Instala Docker, Compose y Java 17.
2. Clona el repo en `/opt/minipedidos`.
3. Levanta **3 RabbitMQ + 3 ZooKeeper + 3 Kafka + Kafka UI**.
4. Compila el backend.
5. Crea el servicio `minipedidos` con `KAFKA_REPLICAS=3`.
6. Crea los tópicos con 3 particiones y 3 réplicas.

Espera a ver `Started MinipedidosApplication` o revisa:

```bash
sudo systemctl status minipedidos --no-pager
curl -s http://localhost:8080/api/salud
```

## 7. Verificar el clúster 3/3

```bash
cd /opt/minipedidos
./scripts/crear-topicos-rf3.sh
./scripts/verificar-cluster-kafka.sh
```

Debe mostrar `PartitionCount: 3` y `ReplicationFactor: 3`.

## 8. URLs para la presentación

Reemplaza `IP_PUBLICA` por la IP obtenida:

| Recurso | URL |
|---|---|
| Panel MiniPedidos | `http://IP_PUBLICA:8080/` |
| Administración Kafka | `http://IP_PUBLICA:8080/admin/index.html` |
| Kafka UI | `http://IP_PUBLICA:8081` |
| RabbitMQ | `http://IP_PUBLICA:15672` (`minipedidos` / `minipedidos`) |

## 9. Guardar datos de la instancia

```bash
cat > minipedidos-p3.env <<EOF
INSTANCE_ID=$INSTANCE_ID
PUBLIC_IP=$PUBLIC_IP
KEY_NAME=$KEY_NAME
KEY_FILE=$KEY_FILE
SG_ID=$SG_ID
EOF

cat minipedidos-p3.env
```

## 10. Apagar y borrar todo al terminar

```bash
source minipedidos-p3.env

aws ec2 terminate-instances --instance-ids "$INSTANCE_ID"
aws ec2 wait instance-terminated --instance-ids "$INSTANCE_ID"
aws ec2 delete-security-group --group-id "$SG_ID"
aws ec2 delete-key-pair --key-name "$KEY_NAME"
rm -f "$KEY_FILE"

echo "Recursos eliminados"
```

> La EC2 t3.large cuesta aproximadamente USD 0.08/hora. Termínala al finalizar
> la presentación para no seguir gastando.

## Problemas frecuentes

| Problema | Solución |
|---|---|
| `VPC_ID` es `None` | Usa una VPC/subred existente con `export VPC_ID=...` y `export SUBNET_ID=...` |
| `InvalidKeyPair.Duplicate` | El script usa un nombre con timestamp; si persiste, cambia `KEY_NAME` |
| `InvalidGroup.Duplicate` | Igual: el nombre lleva timestamp |
| `InsufficientInstanceCapacity` | Prueba otra zona (`--subnet-id` de otra AZ) o `t3.xlarge` |
| No abre 8080 | Revisa Security Group y `sudo systemctl status minipedidos` |
| Topics con réplica 1 | `docker compose -f docker-compose-eft.yml down -v` y vuelve a subir |
| La app no conecta a Kafka | Debe usar `KAFKA_BOOTSTRAP_SERVERS=localhost:29092` |
| RabbitMQ no acepta login | Usa `minipedidos` / `minipedidos`, no `guest` |
