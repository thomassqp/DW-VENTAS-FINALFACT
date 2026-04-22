using Microsoft.Data.SqlClient;
using DW_VENTAS.Services;
using System;
using System.Collections.Generic;

namespace DW_VENTAS
    {
        class Program
        {
            static void Main(string[] args)
            {
                string connectionEtl = "Server=.;Database=ETL;Integrated Security=True;TrustServerCertificate=True;";
                string connectionDw = "Server=.;Database=dw_ventas;Integrated Security=True;TrustServerCertificate=True;";

                Console.WriteLine("   ETL PIPELINE: DW-VENTAS (ITLA)");


                try
                {
                    // Aquí usamos el nombre correcto
                    EtlService etl = new EtlService(connectionEtl, connectionDw);
                    etl.ProcesarDimensiones();

                    Console.WriteLine("\n[SUCCESS] Datos cargados correctamente.");
                }
                catch (Exception ex)
                {
                    Console.WriteLine($"\n[ERROR] {ex.Message}");
                }

                Console.WriteLine("=================================================");
                Console.ReadKey();
            }
        }
    }