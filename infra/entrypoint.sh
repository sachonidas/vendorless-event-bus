#!/bin/sh
set -e

# Instalar dependencias si vendor/ no existe
if [ ! -d "/app/vendor" ]; then
    echo "📦 Installing dependencies..."
    cd /app && composer install --quiet --no-interaction
    echo "✅ Dependencies installed."
fi

# Ejecutar el comando que venga (event-relay_old.php, etc.)
exec "$@"