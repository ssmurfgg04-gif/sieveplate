#!/usr/bin/env bash
# Certificates of your own, for HTTPS between machines you run (docs/tls.md):
#
#   deploy/make-certs.sh certs 10.0.0.11 10.0.0.12 minio.internal
#
# makes, in certs/: a certificate authority (ca.pem, ca.key; kept if it is
# there), and a certificate and key per machine (10.0.0.11.pem,
# 10.0.0.11.key, ...). Several names for one machine: 'n1=n1.lan,10.0.0.11'.
# Run it again to renew. Copy ca.pem everywhere, each key only to its
# machine, and ca.key nowhere.
set -euo pipefail
[ $# -ge 2 ] || { sed -n '2,12s/^# \{0,1\}//p' "$0"; exit 2; }
dir=$1; shift
umask 077
mkdir -p "$dir"
tmp=$(mktemp -d); trap 'rm -rf "$tmp"' EXIT
# P-384: the 256-bit curves are on their way out (docs/tls.md).
new_key() { openssl ecparam -name secp384r1 -genkey -noout | openssl pkcs8 -topk8 -nocrypt -out "$1"; }

if [ ! -f "$dir/ca.key" ]; then
  cat > "$tmp/ca.cnf" <<EOF
[req]
distinguished_name = dn
x509_extensions = ext
prompt = no
[dn]
CN = sieveplate private authority $(openssl rand -hex 4)
[ext]
basicConstraints = critical, CA:TRUE
keyUsage = critical, keyCertSign, cRLSign
subjectKeyIdentifier = hash
EOF
  new_key "$tmp/ca.key"
  openssl req -x509 -new -sha384 -days 3650 -config "$tmp/ca.cnf" -key "$tmp/ca.key" -out "$dir/ca.pem"
  mv "$tmp/ca.key" "$dir/ca.key"
fi

for m in "$@"; do
  name=${m%%=*}
  san=""
  IFS=, read -ra all <<< "${m#*=}"
  for a in "${all[@]}"; do
    case "$a" in
      *:* | *[!0-9.]*) kind=DNS; [[ $a == *:* ]] && kind=IP ;;
      *) kind=IP ;;
    esac
    san+="${san:+,}$kind:$a"
  done
  cat > "$tmp/ext" <<EOF
basicConstraints = critical, CA:FALSE
keyUsage = critical, digitalSignature
extendedKeyUsage = serverAuth
subjectKeyIdentifier = hash
authorityKeyIdentifier = keyid
subjectAltName = $san
EOF
  # Written aside and moved, the certificate last: a running node that
  # looks in between finds no half-written file.
  new_key "$tmp/key"
  openssl req -new -sha384 -key "$tmp/key" -subj "/CN=${name:0:64}" -out "$tmp/csr"
  openssl x509 -req -sha384 -days 397 -in "$tmp/csr" -CA "$dir/ca.pem" -CAkey "$dir/ca.key" \
    -set_serial "0x$(openssl rand -hex 16 | sed 's/^./1/')" -extfile "$tmp/ext" -out "$tmp/pem" 2> /dev/null
  mv "$tmp/key" "$dir/$name.key"
  mv "$tmp/pem" "$dir/$name.pem"
  echo "$dir/$name.pem  ($san)"
done
chmod 644 "$dir"/*.pem
