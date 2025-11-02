import java.util.concurrent.{Executors, LinkedBlockingQueue}

// An actor is just something you can send messages to
trait Actor[T]:
  def !(msg: T): Unit

// Simple actor implementation
class SimpleActor[T](handler: T => Unit):
  private val mailbox = new LinkedBlockingQueue[T]()
  private val executor = Executors.newSingleThreadExecutor()
  
  // Start processing messages in background
  executor.submit(new Runnable:
    def run(): Unit =
      while true do
        val msg = mailbox.take() // Blocks until message arrives
        try
          handler(msg)
        catch
          case e: Exception => 
            println(s"Error: ${e.getMessage}")
  )
  
  // Send a message (just adds to queue and returns immediately)
  def !(msg: T): Unit = 
    mailbox.offer(msg)
  
  def shutdown(): Unit = 
    executor.shutdown()

// Example usage
object MinimalActorExample:
  
  def main(args: Array[String]): Unit =
    
    // Example 1: Simple printer actor
    println("=== Simple Printer ===")
    val printer = SimpleActor[String] { msg =>
      println(s"Received: $msg")
    }
    
    printer ! "Hello"
    printer ! "World"
    printer ! "Async messages!"
    
    Thread.sleep(500)
    
    // Example 2: Counter actor
    println("\n=== Counter ===")
    var count = 0
    val counter = SimpleActor[String] { msg =>
      msg match
        case "inc" => 
          count += 1
          println(s"Count: $count")
        case "dec" => 
          count -= 1
          println(s"Count: $count")
        case other => 
          println(s"Unknown: $other")
    }
    
    counter ! "inc"
    counter ! "inc"
    counter ! "inc"
    counter ! "dec"
    
    Thread.sleep(500)
    
    // Example 3: Show async nature
    println("\n=== Async Demo ===")
    val slow = SimpleActor[Int] { num =>
      Thread.sleep(200) // Simulate slow work
      println(s"Processed: $num")
    }
    
    println("Sending 3 messages...")
    slow ! 1
    slow ! 2
    slow ! 3
    println("All messages sent! (but not processed yet)")
    
    Thread.sleep(1000)
    
    // Cleanup
    printer.shutdown()
    counter.shutdown()
    slow.shutdown()