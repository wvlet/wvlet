package wvlet.lang.runner

/** Folders under `target/` for new warehouses and databases */
trait NewWarehouses:
  /** A path that doesn't exist yet */
  protected def newWarehouse(): String =
    s"target/engine-warehouse/${System.nanoTime()}-${scala.util.Random.nextInt(1000000)}"

end NewWarehouses
