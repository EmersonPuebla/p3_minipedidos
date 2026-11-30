# Solo crear la EC2 con AWS CLI

> Este documento crea **únicamente la instancia EC2**, key pair y Security Group.
> No instala Docker, Kafka ni el proyecto: eso se hace después dentro de la máquina por SSH.

## 1. Instalar y configurar AWS CLI

En Arch Linux:

```bash
sudo pacman -S aws-cli
```

En Ubuntu/Debian:

```bash
sudo apt update && sudo apt install -y awscli
```

Configurar credenciales y región:

```bash
aws configure
# AWS Access Key ID: ...
# AWS Secret Access Key: ...
# Default region name: us-east-1
# Default output format: json
```

Verificar:

```bash
aws --version
aws sts get-caller-identity
aws configure get region
```

Si no tienes credenciales, créalas en AWS IAM → Users → Security credentials.
Permisos mínimos: `ec2:RunInstances`, `ec2:CreateKeyPair`, `ec2:CreateSecurityGroup`,
`ec2:AuthorizeSecurityGroupIngress`, `ec2:Describe*`, `ec2:TerminateInstances`,
`ec2:DeleteSecurityGroup`, `ec2:DeleteKeyPair`.

---

## 2. Crear la instancia (copiar y pegar)

Ejecuta todo este bloque en la misma terminal:

```bash
set -euo pipefail

export AWS_REGION="$(aws configure get region)"
export AWS_REGION="${AWS_REGION:-us-east-1}"
export AWS_DEFAULT_REGION="$AWS_REGION"

# AMI Ubuntu 24.04 LTS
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

# VPC y subred por defecto
VPC_ID=$(aws ec2 describe-vpcs \
  --filters Name=is-default,Values=true \
  --query 'Vpcs[0].VpcId' --output text)

SUBNET_ID=$(aws ec2 describe-subnets \
  --filters Name=vpc-id,Values="$VPC_ID" Name=default-for-az,Values=true \
  --query 'Subnets[0].SubnetId' --output text)

# Key pair
MY_IP=$(curl -s https://checkip.amazonaws.com | tr -d '\n')
KEY_NAME="minipedidos-p3-key-$(date +%s)"
KEY_FILE="${KEY_NAME}.pem"

aws ec2 create-key-pair \
  --key-name "$KEY_NAME" \
  --query 'KeyMaterial' \
  --output text > "$KEY_FILE"
chmod 400 "$KEY_FILE"

# Security Group
SG_NAME="minipedidos-p3-sg-$(date +%s)"
SG_ID=$(aws ec2 create-security-group \
  --group-name "$SG_NAME" \
  --description "MiniPedidos P3" \
  --vpc-id "$VPC_ID" \
  --query GroupId --output text)

# SSH solo desde tu IP
aws ec2 authorize-security-group-ingress \
  --group-id "$SG_ID" --protocol tcp --port 22 --cidr "${MY_IP}/32"

# Puertos de la demo (panel, Kafka UI, RabbitMQ)
aws ec2 authorize-security-group-ingress \
  --group-id "$SG_ID" --protocol tcp --port 8080 --cidr 0.0.0.0/0
aws ec2 authorize-security-group-ingress \
  --group-id "$SG_ID" --protocol tcp --port 8081 --cidr 0.0.0.0/0
aws ec2 authorize-security-group-ingress \
  --group-id "$SG_ID" --protocol tcp --port 15672 --cidr 0.0.0.0/0

# Instancia t3.large, Ubuntu 24.04, disco 30 GB
INSTANCE_ID=$(aws ec2 run-instances \
  --image-id "$AMI_ID" \
  --instance-type t3.large \
  --key-name "$KEY_NAME" \
  --security-group-ids "$SG_ID" \
  --subnet-id "$SUBNET_ID" \
  --associate-public-ip-address \
  --block-device-mappings "[{\"DeviceName\":\"${ROOT_DEVICE}\",\"Ebs\":{\"VolumeSize\":30,\"VolumeType\":\"gp3\",\"DeleteOnTermination\":true}}]" \
  --tag-specifications 'ResourceType=instance,Tags=[{Key=Name,Value=minipedidos-p3}]' \
  --query 'Instances[0].InstanceId' \
  --output text)

aws ec2 wait instance-running --instance-ids "$INSTANCE_ID"
aws ec2 wait instance-status-ok --instance-ids "$INSTANCE_ID"

PUBLIC_IP=$(aws ec2 describe-instances \
  --instance-ids "$INSTANCE_ID" \
  --query 'Reservations[0].Instances[0].PublicIpAddress' \
  --output text)

echo
echo "EC2 creada"
echo "INSTANCE_ID=$INSTANCE_ID"
echo "PUBLIC_IP=$PUBLIC_IP"
echo "KEY_FILE=$KEY_FILE"
echo "SG_ID=$SG_ID"
echo
echo "SSH: ssh -i $KEY_FILE ubuntu@$PUBLIC_IP"
```

Al terminar tendrás algo como:

```text
EC2 creada
INSTANCE_ID=i-0123456789abcdef0
PUBLIC_IP=54.123.45.67
KEY_FILE=minipedidos-p3-key-1234567890.pem
SG_ID=sg-0123456789abcdef0
```

---

## 3. Entrar a la EC2

```bash
ssh -i "$KEY_FILE" ubuntu@"$PUBLIC_IP"
```

Si SSH dice `Permission denied`, revisa que estés usando la key correcta y que tu IP
esté en el Security Group. Si cambias de red, agrega tu nueva IP:

```bash
MY_IP=$(curl -s https://checkip.amazonaws.com | tr -d '\n')
aws ec2 authorize-security-group-ingress \
  --group-id "$SG_ID" --protocol tcp --port 22 --cidr "${MY_IP}/32"
```

Ya dentro de la EC2, el resto (Docker, Kafka, Rabbit, repo) se hace aparte.

---

## 4. Guardar los datos de la instancia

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

---

## 5. Apagar y borrar todo al terminar

```bash
source minipedidos-p3.env

aws ec2 terminate-instances --instance-ids "$INSTANCE_ID"
aws ec2 wait instance-terminated --instance-ids "$INSTANCE_ID"
aws ec2 delete-security-group --group-id "$SG_ID"
aws ec2 delete-key-pair --key-name "$KEY_NAME"
rm -f "$KEY_FILE"

echo "EC2, key pair y Security Group eliminados"
```

> t3.large cuesta aproximadamente USD 0.08/hora. Termínala al finalizar.

---

## Problemas frecuentes

| Error | Causa / solución |
|---|---|
| `Unable to locate credentials` | Ejecuta `aws configure` o revisa `~/.aws/credentials` |
| `VPC_ID` vacío o `None` | No hay VPC default; exporta `VPC_ID` y `SUBNET_ID` de una VPC existente |
| `InvalidKeyPair.Duplicate` | El nombre lleva timestamp; si persiste, cambia `KEY_NAME` |
| `InvalidGroup.Duplicate` | Igual, el nombre lleva timestamp |
| `InsufficientInstanceCapacity` | Prueba otra zona o `t3.xlarge` |
| `UnauthorizedOperation` | Tu usuario IAM no tiene permisos de EC2 |
| No abre 8080/8081/15672 | Revisa el Security Group y que la instancia tenga IP pública |
| No puedo entrar por SSH | Tu IP cambió; agrega la nueva IP al puerto 22 |
