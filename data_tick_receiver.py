import socket
import psycopg2
from datetime import datetime, timedelta
import select


DB_CONFIG = {
    'host': 'localhost',
    'database': 'forex_data',
    'user': 'user',
    'password': 'Password',
    'port': "number port"
}

TIMEOUT_SEGUNDOS = 30
VELAS_ESPERADAS = 5000 

print("="*60)
print("FOREX RECEIVER - 5000 VELAS + TICKS EN TIEMPO REAL")
print(f"Fecha: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
print("="*60)

conn = psycopg2.connect(**DB_CONFIG)
cursor = conn.cursor()
print("Conectado a PostgreSQL\n")

def guardar_vela(vela):
    try:
        cursor.execute("""
            INSERT INTO candles (symbol, timeframe, timestamp, open, high, low, close, volume)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (symbol, timeframe, timestamp) DO NOTHING
        """, (
            vela['symbol'],
            vela['timeframe'],
            vela['timestamp'],
            vela['open'],
            vela['high'],
            vela['low'],
            vela['close'],
            vela['volume']
        ))
        conn.commit()
        return cursor.rowcount > 0
    except Exception as e:
        print(f"Error guardando vela: {e}")
        conn.rollback()
        return False


def guardar_tick(tick):
    try:
        cursor.execute("""
            INSERT INTO ticks (tick_time, bid, ask, mid)
            VALUES (%s, %s, %s, %s)
        """, (
            tick['timestamp'],
            tick['bid'],
            tick['ask'],
            tick['mid']
        ))
        conn.commit()
        return True
    except Exception as e:
        print(f"Error guardando tick: {e}")
        conn.rollback()
        return False


def parsear_mensaje(linea):
    try:
        linea = linea.strip()
        if not linea:
            return None
        
        partes = linea.split(',')
        
        if partes[0] == 'CANDLE':
            if len(partes) != 9:
                return None
            
            return {
                'tipo': 'VELA',
                'symbol': partes[1],
                'timeframe': partes[2],
                'timestamp': datetime.fromisoformat(partes[3].replace('Z', '+00:00')),
                'open': float(partes[4]),
                'high': float(partes[5]),
                'low': float(partes[6]),
                'close': float(partes[7]),
                'volume': int(float(partes[8]))
            }
        else:
            if len(partes) != 4:
                return None
            
            return {
                'tipo': 'TICK',
                'timestamp': datetime.fromisoformat(partes[0].replace('Z', '+00:00')),
                'bid': float(partes[1]),
                'ask': float(partes[2]),
                'mid': float(partes[3])
            }
    except:
        return None



sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
sock.bind(('127.0.0.1', 9999))
sock.listen(1)

print("Esperando cTrader en puerto 9999...\n")

conn_sock, addr = sock.accept()
print(f"Conectado: {addr}")
print(f"   Hora: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}\n")


velas_guardadas = 0
velas_duplicadas = 0
ticks_guardados = 0
carga_historica_completa = False
ultimo_dato_recibido = datetime.now()
tiempo_inicio_carga = datetime.now()

#main loop
buffer = ""

try:
    while True:
        ready = select.select([conn_sock], [], [], 5.0)
        
        if ready[0]:
            data = conn_sock.recv(4096)
            
            if not data:
                print(f"\nConexión cerrada")
                print(f"   Hora: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
                break
            
            ultimo_dato_recibido = datetime.now()
            buffer += data.decode('utf-8')
            
            while '\n' in buffer:
                linea, buffer = buffer.split('\n', 1)
                mensaje = parsear_mensaje(linea)
                
                if mensaje:
                    if mensaje['tipo'] == 'VELA':
                        if guardar_vela(mensaje):
                            velas_guardadas += 1
                            
                            # Mostrar progreso cada 500 velas (para 5000 velas)
                            if velas_guardadas % 500 == 0:
                                total_procesadas = velas_guardadas + velas_duplicadas
                                porcentaje = (total_procesadas / VELAS_ESPERADAS * 100) if VELAS_ESPERADAS > 0 else 0
                                print(f" Progreso: {velas_guardadas:>4} guardadas | "
                                      f"{velas_duplicadas:>4} duplicadas | "
                                      f"Total: {total_procesadas:>4}/{VELAS_ESPERADAS} ({porcentaje:.1f}%)")
                        else:
                            velas_duplicadas += 1
                            
                            # Mostrar duplicadas cada 500
                            if velas_duplicadas % 500 == 0:
                                print(f"  {velas_duplicadas} velas duplicadas ignoradas")
                        
                        # Detectar cuando termina carga histórica
                        total_procesadas = velas_guardadas + velas_duplicadas
                        
                        if not carga_historica_completa and total_procesadas >= VELAS_ESPERADAS:
                            tiempo_carga = (datetime.now() - tiempo_inicio_carga).total_seconds()
                            
                            print("\n" + "="*60)
                            print("CARGA HISTÓRICA COMPLETA")
                            print("="*60)
                            print(f"   Velas guardadas:   {velas_guardadas:>5}")
                            print(f"   Velas duplicadas:  {velas_duplicadas:>5}")
                            print(f"   Total procesadas:  {total_procesadas:>5}")
                            print(f"   Tiempo de carga:   {tiempo_carga:.1f} segundos")
                            print(f"   Hora completado:   {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
                            
                            # Consultar rango de fechas en BD
                            try:
                                cursor.execute("""
                                    SELECT MIN(timestamp), MAX(timestamp) 
                                    FROM candles 
                                    WHERE timeframe = '5m'
                                """)
                                min_ts, max_ts = cursor.fetchone()
                                if min_ts and max_ts:
                                    print(f"   Rango de fechas:")
                                    print(f"     Desde: {min_ts}")
                                    print(f"     Hasta: {max_ts}")
                                    dias = (max_ts - min_ts).days
                                    print(f"     Días:  {dias}")
                            except:
                                pass
                            
                            print("="*60)
                            print("\nEsperando ticks en tiempo real...\n")
                            carga_historica_completa = True
                    
                    elif mensaje['tipo'] == 'TICK':
                        if guardar_tick(mensaje):
                            ticks_guardados += 1
                            
                            # MOSTRAR TODOS LOS TICKS
                            print(f"TICK #{ticks_guardados:>6}: "
                                  f"{mensaje['timestamp'].strftime('%H:%M:%S.%f')[:-3]} | "
                                  f"Bid:{mensaje['bid']:.5f} Ask:{mensaje['ask']:.5f} Mid:{mensaje['mid']:.5f}")
        
        else:
            tiempo_sin_datos = (datetime.now() - ultimo_dato_recibido).total_seconds()
            
            if tiempo_sin_datos > TIMEOUT_SEGUNDOS:
                ahora = datetime.now()
                print(f"\nSIN DATOS por {int(tiempo_sin_datos)}s")
                print(f"   Ahora: {ahora.strftime('%Y-%m-%d %H:%M:%S')}")
                print(f"   Último dato: {ultimo_dato_recibido.strftime('%H:%M:%S')}")
                
                # Si estamos en carga histórica, mostrar progreso
                if not carga_historica_completa:
                    total = velas_guardadas + velas_duplicadas
                    print(f"   Progreso carga: {total}/{VELAS_ESPERADAS}")
                
                print()
                
                try:
                    conn_sock.send(b'')
                except:
                    print("    Socket cerrado")
                    break
                
                ultimo_dato_recibido = datetime.now()

except KeyboardInterrupt:
    print(f"\n\n  Detenido por usuario - {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}\n")

except Exception as e:
    print(f"\n ERROR: {e}")
    import traceback
    traceback.print_exc()

finally:
    print("="*60)
    print("RESUMEN FINAL")
    print("="*60)
    print(f"Hora final:        {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
    print(f"Velas guardadas:   {velas_guardadas:>6}")
    print(f"Velas duplicadas:  {velas_duplicadas:>6}")
    print(f"Ticks guardados:   {ticks_guardados:>6}")
    
    try:
        cursor.execute("SELECT COUNT(*) FROM candles WHERE timeframe = '5m'")
        total_velas = cursor.fetchone()[0]
        cursor.execute("SELECT COUNT(*) FROM ticks")
        total_ticks = cursor.fetchone()[0]
        
        cursor.execute("""
            SELECT MIN(timestamp), MAX(timestamp) 
            FROM candles 
            WHERE timeframe = '5m'
        """)
        min_ts, max_ts = cursor.fetchone()
        
        print(f"\nTotales en BD:")
        print(f"  Velas 5m:      {total_velas:>6}")
        print(f"  Ticks:         {total_ticks:>6}")
        
        if min_ts and max_ts:
            print(f"\nRango de datos:")
            print(f"  Desde: {min_ts}")
            print(f"  Hasta: {max_ts}")
            print(f"  Días:  {(max_ts - min_ts).days}")
    except:
        pass
    
    print("="*60)
    
    try:
        conn_sock.close()
        sock.close()
        cursor.close()
        conn.close()
        print("Conexiones cerradas\n")
    except:
        pass