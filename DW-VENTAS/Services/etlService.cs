using Microsoft.Data.SqlClient;
using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;

namespace DW_VENTAS.Services
{
    public class EtlService
    {
        private readonly string _connEtl;
        private readonly string _connDw;
        private static readonly Random _rng = new Random();

        public EtlService(string connEtl, string connDw)
        {
            _connEtl = connEtl;
            _connDw = connDw;
        }

        private static void Ejecutar(SqlConnection conn, string sql)
        {
            using var cmd = new SqlCommand(sql, conn);
            cmd.ExecuteNonQuery();
        }

        private static string LeerCampo(SqlDataReader reader, string columna)
        {
            return reader[columna] == DBNull.Value || string.IsNullOrWhiteSpace(reader[columna].ToString())
                ? "N/A"
                : reader[columna].ToString()!.Trim();
        }

        private static Dictionary<string, int> CargarDiccionario(SqlConnection conn, string sql)
        {
            var dic = new Dictionary<string, int>(StringComparer.OrdinalIgnoreCase);
            using var cmd = new SqlCommand(sql, conn);
            using var r = cmd.ExecuteReader();
            while (r.Read())
            {
                string key = r.GetString(0);
                int id = r.GetInt32(1);
                if (!dic.ContainsKey(key)) dic[key] = id;
            }
            return dic;
        }

        // ── Orquestador principal ────────────────────────────────────
        public void ProcesarDimensiones()
        {
            using var sConn = new SqlConnection(_connEtl);
            using var dConn = new SqlConnection(_connDw);
            sConn.Open();
            dConn.Open();

            Console.WriteLine("\n[ETL] Deshabilitando constraints...");
            Ejecutar(dConn, "EXEC sp_MSforeachtable 'ALTER TABLE ? NOCHECK CONSTRAINT ALL'");

            Console.WriteLine("[ETL] Limpiando tablas...");
            Ejecutar(dConn, "DELETE FROM FACT_VENTAS");
            Ejecutar(dConn, "DELETE FROM DIM_CLIENTE");
            Ejecutar(dConn, "DELETE FROM DIM_PRODUCTO");
            Ejecutar(dConn, "DELETE FROM DIM_UBICACION");
            Ejecutar(dConn, "DELETE FROM DIM_TIEMPO");
            Ejecutar(dConn, "DELETE FROM DIM_VENDEDOR");
            Console.WriteLine("[ETL] ✔ Tablas limpias.");

            CargarDimCliente(sConn, dConn);
            CargarDimProducto(sConn, dConn);
            CargarDimUbicacion(sConn, dConn);
            CargarDimTiempo(sConn, dConn);
            CargarDimVendedor(dConn);

            CargarFactVentas(sConn, dConn);

            Console.WriteLine("\n[ETL] Reactivando constraints...");
            Ejecutar(dConn, "EXEC sp_MSforeachtable 'ALTER TABLE ? WITH CHECK CHECK CONSTRAINT ALL'");
            Console.WriteLine("[ETL] ✔ Pipeline completado exitosamente.");
        }

        // ── 1. DIM_CLIENTE ──────────────────────────────────────────
        private static void CargarDimCliente(SqlConnection sConn, SqlConnection dConn)
        {
            Console.WriteLine("\n[ETL] → Procesando DIM_CLIENTE...");

            var clientes = new List<(string Nombre, string Pais, string Ciudad, string Email, string Tel)>();

            using (var cmdSel = new SqlCommand(
                "SELECT firstName, lastName, city, country, email, phone FROM customers", sConn))
            using (var reader = cmdSel.ExecuteReader())
            {
                while (reader.Read())
                {
                    clientes.Add((
                        Nombre: $"{LeerCampo(reader, "firstName")} {LeerCampo(reader, "lastName")}",
                        Pais: LeerCampo(reader, "country"),
                        Ciudad: LeerCampo(reader, "city"),
                        Email: LeerCampo(reader, "email"),
                        Tel: LeerCampo(reader, "phone")
                    ));
                }
            }

            const string insertSql = @"
                INSERT INTO DIM_CLIENTE
                    (codigo_cliente, nombre_cliente, tipo_cliente, segmento,
                     pais, region, ciudad, email, telefono,
                     activo, fuente_origen, fecha_carga)
                VALUES
                    (@cod, @nom, @tipo, @seg,
                     @pai, @reg, @ciu, @mail, @tel,
                     @act, @fuen, @fec)";

            int filas = 0;
            foreach (var c in clientes)
            {
                using var cmdIns = new SqlCommand(insertSql, dConn);
                cmdIns.Parameters.AddWithValue("@cod", $"C-{filas + 1:D4}");
                cmdIns.Parameters.AddWithValue("@nom", c.Nombre);
                cmdIns.Parameters.AddWithValue("@tipo", "Individual");
                cmdIns.Parameters.AddWithValue("@seg", "General");
                cmdIns.Parameters.AddWithValue("@pai", c.Pais);
                cmdIns.Parameters.AddWithValue("@reg", "N/A");
                cmdIns.Parameters.AddWithValue("@ciu", c.Ciudad);
                cmdIns.Parameters.AddWithValue("@mail", c.Email);
                cmdIns.Parameters.AddWithValue("@tel", c.Tel);
                cmdIns.Parameters.AddWithValue("@act", 1);
                cmdIns.Parameters.AddWithValue("@fuen", "Sistema ETL C#");
                cmdIns.Parameters.AddWithValue("@fec", DateTime.Now);
                cmdIns.ExecuteNonQuery();
                filas++;
            }

            Console.WriteLine($"[ETL]   ✔ DIM_CLIENTE: {filas} filas insertadas.");
        }

        // ── 2. DIM_PRODUCTO ─────────────────────────────────────────
        private static void CargarDimProducto(SqlConnection sConn, SqlConnection dConn)
        {
            Console.WriteLine("\n[ETL] → Procesando DIM_PRODUCTO...");

            var productos = new List<(string Nombre, string Categoria, decimal Precio)>();

            using (var cmdSel = new SqlCommand(
                "SELECT product_name, category, price FROM products", sConn))
            using (var reader = cmdSel.ExecuteReader())
            {
                while (reader.Read())
                {
                    productos.Add((
                        Nombre: LeerCampo(reader, "product_name"),
                        Categoria: LeerCampo(reader, "category"),
                        Precio: reader["price"] == DBNull.Value
                                   ? 0m
                                   : Convert.ToDecimal(reader["price"])
                    ));
                }
            }

            const string insertSql = @"
                INSERT INTO DIM_PRODUCTO
                    (codigo_producto, nombre_producto, descripcion,
                     categoria, precio_lista, activo, fuente_origen, fecha_carga)
                VALUES
                    (@cod, @nom, @desc, @cat, @pre, @act, @fuen, @fec)";

            int filas = 0;
            foreach (var p in productos)
            {
                using var cmdIns = new SqlCommand(insertSql, dConn);
                cmdIns.Parameters.AddWithValue("@cod", $"P-{filas + 1:D4}");
                cmdIns.Parameters.AddWithValue("@nom", p.Nombre);
                cmdIns.Parameters.AddWithValue("@desc", "Producto importado vía ETL");
                cmdIns.Parameters.AddWithValue("@cat", p.Categoria);
                cmdIns.Parameters.AddWithValue("@pre", p.Precio);
                cmdIns.Parameters.AddWithValue("@act", 1);
                cmdIns.Parameters.AddWithValue("@fuen", "Sistema ETL C#");
                cmdIns.Parameters.AddWithValue("@fec", DateTime.Now);
                cmdIns.ExecuteNonQuery();
                filas++;
            }

            Console.WriteLine($"[ETL]   ✔ DIM_PRODUCTO: {filas} filas insertadas.");
        }

        // ── 3. DIM_UBICACION ────────────────────────────────────────
        private static void CargarDimUbicacion(SqlConnection sConn, SqlConnection dConn)
        {
            Console.WriteLine("\n[ETL] → Procesando DIM_UBICACION...");

            var ubicaciones = new List<(string Pais, string Ciudad)>();

            using (var cmdSel = new SqlCommand(@"
                SELECT DISTINCT city, country
                FROM customers
                WHERE city IS NOT NULL AND country IS NOT NULL", sConn))
            using (var reader = cmdSel.ExecuteReader())
            {
                while (reader.Read())
                {
                    ubicaciones.Add((
                        Pais: LeerCampo(reader, "country"),
                        Ciudad: LeerCampo(reader, "city")
                    ));
                }
            }

            const string insertSql = @"
                INSERT INTO DIM_UBICACION (pais, region, ciudad, codigo_postal)
                VALUES (@pai, @reg, @ciu, @cp)";

            int filas = 0;
            foreach (var u in ubicaciones)
            {
                using var cmdIns = new SqlCommand(insertSql, dConn);
                cmdIns.Parameters.AddWithValue("@pai", u.Pais);
                cmdIns.Parameters.AddWithValue("@reg", "N/A");
                cmdIns.Parameters.AddWithValue("@ciu", u.Ciudad);
                cmdIns.Parameters.AddWithValue("@cp", "00000");
                cmdIns.ExecuteNonQuery();
                filas++;
            }

            Console.WriteLine($"[ETL]   ✔ DIM_UBICACION: {filas} filas insertadas.");
        }

        // ── 4. DIM_TIEMPO ───────────────────────────────────────────
        private static void CargarDimTiempo(SqlConnection sConn, SqlConnection dConn)
        {
            Console.WriteLine("\n[ETL] → Procesando DIM_TIEMPO...");

            var fechas = new List<DateTime>();

            using (var cmd = new SqlCommand(
                "SELECT DISTINCT CAST(orderDate AS DATE) FROM orders WHERE orderDate IS NOT NULL",
                sConn))
            using (var r = cmd.ExecuteReader())
            {
                while (r.Read())
                    fechas.Add(r.GetDateTime(0));
            }

            const string insertSql = @"
                INSERT INTO DIM_TIEMPO
                    (fecha, dia, mes, nombre_mes, trimestre, anio, semana_anio, es_fin_semana)
                VALUES
                    (@fecha, @dia, @mes, @nmes, @trim, @anio, @sem, @finsem)";

            int filas = 0;
            foreach (var f in fechas)
            {
                using (var cmdCheck = new SqlCommand(
                    "SELECT COUNT(1) FROM DIM_TIEMPO WHERE fecha = @f", dConn))
                {
                    cmdCheck.Parameters.AddWithValue("@f", f.Date);
                    int existe = (int)cmdCheck.ExecuteScalar();
                    if (existe > 0) continue;
                }

                using var cmd = new SqlCommand(insertSql, dConn);
                cmd.Parameters.AddWithValue("@fecha", f.Date);
                cmd.Parameters.AddWithValue("@dia", f.Day);
                cmd.Parameters.AddWithValue("@mes", f.Month);
                cmd.Parameters.AddWithValue("@nmes", f.ToString("MMMM",
                    CultureInfo.GetCultureInfo("es-ES")));
                cmd.Parameters.AddWithValue("@trim", (f.Month - 1) / 3 + 1);
                cmd.Parameters.AddWithValue("@anio", f.Year);
                cmd.Parameters.AddWithValue("@sem", ISOWeek.GetWeekOfYear(f));
                cmd.Parameters.AddWithValue("@finsem", (f.DayOfWeek == DayOfWeek.Saturday ||
                                                         f.DayOfWeek == DayOfWeek.Sunday) ? 1 : 0);
                cmd.ExecuteNonQuery();
                filas++;
            }

            Console.WriteLine($"[ETL]   ✔ DIM_TIEMPO: {filas} filas insertadas.");
        }

        // ── 5. DIM_VENDEDOR ─────────────────────────────────────────
        // Retorna la lista de IDs generados para usarlos en FACT_VENTAS
        private static List<int> CargarDimVendedor(SqlConnection dConn)
        {
            Console.WriteLine("\n[ETL] → Procesando DIM_VENDEDOR...");

            var vendedores = new[]
            {
                ("V-0001", "Margaret Peacock", "North America"),
                ("V-0002", "Nancy Davolio",    "North America"),
                ("V-0003", "Janet Leverling",  "Europe"),
                ("V-0004", "Laura Callahan",   "Europe"),
                ("V-0005", "Andrew Fuller",    "Asia Pacific"),
                ("V-0006", "Robert King",      "Asia Pacific"),
                ("V-0007", "Michael Suyama",   "Latin America"),
                ("V-0008", "Anne Dodsworth",   "International"),
            };

            const string insertSql = @"
                INSERT INTO DIM_VENDEDOR
                    (codigo_vendedor, nombre_vendedor, region, zona, activo)
                OUTPUT INSERTED.id_vendedor
                VALUES (@cod, @nom, @reg, @zona, @act)";

            var ids = new List<int>();
            foreach (var (cod, nom, reg) in vendedores)
            {
                using var cmd = new SqlCommand(insertSql, dConn);
                cmd.Parameters.AddWithValue("@cod", cod);
                cmd.Parameters.AddWithValue("@nom", nom);
                cmd.Parameters.AddWithValue("@reg", reg);
                cmd.Parameters.AddWithValue("@zona", "International");
                cmd.Parameters.AddWithValue("@act", 1);
                var result = cmd.ExecuteScalar();
                if (result != null) ids.Add(Convert.ToInt32(result));
            }

            Console.WriteLine($"[ETL]   ✔ DIM_VENDEDOR: {ids.Count} filas insertadas.");
            return ids;
        }

        // ── 6. FACT_VENTAS ──────────────────────────────────────────
        private static void CargarFactVentas(SqlConnection sConn, SqlConnection dConn)
        {
            Console.WriteLine("\n[ETL] → Procesando FACT_VENTAS...");

            // Cargar IDs de vendedores para asignación aleatoria
            var idsVendedor = new List<int>();
            using (var cmd = new SqlCommand(
                "SELECT id_vendedor FROM DIM_VENDEDOR ORDER BY id_vendedor", dConn))
            using (var r = cmd.ExecuteReader())
            {
                while (r.Read())
                    idsVendedor.Add(r.GetInt32(0));
            }
            if (!idsVendedor.Any()) idsVendedor.Add(1);

            // Mapa: product_id OLTP → id_producto DW
            var dicProducto = new Dictionary<int, int>();
            using (var cmd = new SqlCommand(
                "SELECT id_producto, nombre_producto FROM DIM_PRODUCTO", dConn))
            using (var r = cmd.ExecuteReader())
            {
                var dwProductos = new List<(int id, string nombre)>();
                while (r.Read())
                    dwProductos.Add((r.GetInt32(0), r.GetString(1)));

                using var sConn2 = new SqlConnection(sConn.ConnectionString);
                sConn2.Open();
                using var cmdOltp = new SqlCommand(
                    "SELECT product_id, product_name FROM products", sConn2);
                using var rOltp = cmdOltp.ExecuteReader();
                while (rOltp.Read())
                {
                    int pid = Convert.ToInt32(rOltp["product_id"]);
                    string nombre = rOltp["product_name"].ToString()!.Trim();
                    var match = dwProductos.FirstOrDefault(p =>
                        string.Equals(p.nombre, nombre, StringComparison.OrdinalIgnoreCase));
                    if (match.id != 0)
                        dicProducto[pid] = match.id;
                }
            }

            // Mapa: customer_id OLTP → id_cliente DW
            var dicCliente = new Dictionary<int, int>();
            using (var cmd = new SqlCommand(
                "SELECT id_cliente, nombre_cliente FROM DIM_CLIENTE", dConn))
            using (var r = cmd.ExecuteReader())
            {
                var dwClientes = new List<(int id, string nombre)>();
                while (r.Read())
                    dwClientes.Add((r.GetInt32(0), r.GetString(1)));

                using var sConn2 = new SqlConnection(sConn.ConnectionString);
                sConn2.Open();
                using var cmdOltp = new SqlCommand(
                    "SELECT customer_id, firstName, lastName FROM customers", sConn2);
                using var rOltp = cmdOltp.ExecuteReader();
                while (rOltp.Read())
                {
                    int cid = Convert.ToInt32(rOltp["customer_id"]);
                    string nombre = $"{rOltp["firstName"].ToString()!.Trim()} " +
                                    $"{rOltp["lastName"].ToString()!.Trim()}";
                    var match = dwClientes.FirstOrDefault(c =>
                        string.Equals(c.nombre, nombre, StringComparison.OrdinalIgnoreCase));
                    if (match.id != 0)
                        dicCliente[cid] = match.id;
                }
            }

            // Mapa: ciudad → id_ubicacion DW
            var dicUbicacion = new Dictionary<string, int>(StringComparer.OrdinalIgnoreCase);
            using (var cmd = new SqlCommand(
                "SELECT ciudad, id_ubicacion FROM DIM_UBICACION", dConn))
            using (var r = cmd.ExecuteReader())
            {
                while (r.Read())
                {
                    string ciudad = r.GetString(0);
                    int id = r.GetInt32(1);
                    if (!dicUbicacion.ContainsKey(ciudad))
                        dicUbicacion[ciudad] = id;
                }
            }

            // Mapa: fecha yyyy-MM-dd → id_tiempo DW
            var dicTiempo = new Dictionary<string, int>();
            using (var cmd = new SqlCommand(
                "SELECT CONVERT(VARCHAR(10), fecha, 23), id_tiempo FROM DIM_TIEMPO", dConn))
            using (var r = cmd.ExecuteReader())
            {
                while (r.Read())
                {
                    string key = r.GetString(0);
                    int id = r.GetInt32(1);
                    if (!dicTiempo.ContainsKey(key))
                        dicTiempo[key] = id;
                }
            }

            // Mapa: customer_id OLTP → ciudad
            var dicClienteCiudad = new Dictionary<int, string>();
            using (var cmd = new SqlCommand(
                "SELECT customer_id, city FROM customers WHERE city IS NOT NULL", sConn))
            using (var r = cmd.ExecuteReader())
            {
                while (r.Read())
                {
                    int cid = Convert.ToInt32(r["customer_id"]);
                    string city = r["city"].ToString()!.Trim();
                    if (!dicClienteCiudad.ContainsKey(cid))
                        dicClienteCiudad[cid] = city;
                }
            }

            // Extraer órdenes del OLTP
            const string sqlOltp = @"
                SELECT o.order_id,
                       o.orderDate,
                       o.customer_id,
                       od.order_detail_id,
                       od.product_id,
                       od.quantity,
                       od.totalPrice
                FROM   orders o
                INNER JOIN order_details od
                       ON o.order_id = od.order_id
                ORDER BY o.order_id, od.order_detail_id";

            var filasBruto = new List<(
                int orderId,
                DateTime fecha,
                int customerId,
                int orderDetailId,
                int productId,
                int quantity,
                decimal totalPrice)>();

            using (var cmd = new SqlCommand(sqlOltp, sConn))
            using (var r = cmd.ExecuteReader())
            {
                while (r.Read())
                {
                    filasBruto.Add((
                        orderId: Convert.ToInt32(r["order_id"]),
                        fecha: Convert.ToDateTime(r["orderDate"]),
                        customerId: Convert.ToInt32(r["customer_id"]),
                        orderDetailId: Convert.ToInt32(r["order_detail_id"]),
                        productId: Convert.ToInt32(r["product_id"]),
                        quantity: Convert.ToInt32(r["quantity"]),
                        totalPrice: Convert.ToDecimal(r["totalPrice"])
                    ));
                }
            }

            // Insertar en FACT_VENTAS
            const string insertSql = @"
                INSERT INTO FACT_VENTAS (
                    id_tiempo,       id_producto,     id_cliente,
                    id_vendedor,     id_ubicacion,
                    numero_factura,  linea_factura,
                    cantidad,        precio_unitario,
                    descuento_pct,   subtotal,
                    monto_descuento, total_neto,
                    impuesto,        total_factura,
                    fuente_origen,   fecha_carga)
                VALUES (
                    @idt,  @idp,  @idc,
                    @idv,  @idu,
                    @nfac, @lin,
                    @qty,  @prc,
                    @dsc,  @sub,
                    @mdes, @tnet,
                    @imp,  @tfac,
                    @fuen, @fcarga)";

            int filas = 0;
            foreach (var f in filasBruto)
            {
                // Resolver claves surrogadas
                string fechaKey = f.fecha.ToString("yyyy-MM-dd");
                dicTiempo.TryGetValue(fechaKey, out int idT);
                if (idT == 0) idT = 1;

                dicProducto.TryGetValue(f.productId, out int idP);
                if (idP == 0) idP = 1;

                dicCliente.TryGetValue(f.customerId, out int idC);
                if (idC == 0) idC = 1;

                int idU = 1;
                if (dicClienteCiudad.TryGetValue(f.customerId, out string? ciudad) && ciudad != null)
                    dicUbicacion.TryGetValue(ciudad, out idU);
                if (idU == 0) idU = 1;

                // Asignación aleatoria de vendedor
                int idV = idsVendedor[_rng.Next(idsVendedor.Count)];

                // Cálculo de métricas
                decimal precioUnitario = f.quantity > 0
                    ? Math.Round(f.totalPrice / f.quantity, 2)
                    : f.totalPrice;
                decimal subtotal = f.totalPrice;
                decimal dscPct = 0m;
                decimal mDes = 0m;
                decimal totalNeto = subtotal - mDes;
                decimal impuesto = Math.Round(totalNeto * 0.18m, 2);
                decimal totalFac = totalNeto + impuesto;

                using var cmdIns = new SqlCommand(insertSql, dConn);
                cmdIns.Parameters.AddWithValue("@idt", idT);
                cmdIns.Parameters.AddWithValue("@idp", idP);
                cmdIns.Parameters.AddWithValue("@idc", idC);
                cmdIns.Parameters.AddWithValue("@idv", idV);
                cmdIns.Parameters.AddWithValue("@idu", idU);
                cmdIns.Parameters.AddWithValue("@nfac", f.orderId.ToString());
                cmdIns.Parameters.AddWithValue("@lin", f.orderDetailId);
                cmdIns.Parameters.AddWithValue("@qty", f.quantity);
                cmdIns.Parameters.AddWithValue("@prc", precioUnitario);
                cmdIns.Parameters.AddWithValue("@dsc", dscPct);
                cmdIns.Parameters.AddWithValue("@sub", subtotal);
                cmdIns.Parameters.AddWithValue("@mdes", mDes);
                cmdIns.Parameters.AddWithValue("@tnet", totalNeto);
                cmdIns.Parameters.AddWithValue("@imp", impuesto);
                cmdIns.Parameters.AddWithValue("@tfac", totalFac);
                cmdIns.Parameters.AddWithValue("@fuen", "Sistema ETL C#");
                cmdIns.Parameters.AddWithValue("@fcarga", DateTime.Now);
                cmdIns.ExecuteNonQuery();
                filas++;
            }

            Console.WriteLine($"[ETL]   ✔ FACT_VENTAS: {filas} filas insertadas.");
        }
    }
}