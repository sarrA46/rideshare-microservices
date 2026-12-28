package tn.rideshare;
import java.time.Instant;
import java.util.*;
import jakarta.persistence.*;
import jakarta.validation.Valid;
import jakarta.validation.constraints.*;
import org.springframework.amqp.core.*;
import org.springframework.amqp.core.Queue;
import org.springframework.data.jpa.repository.Query;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.amqp.support.converter.*;
import org.springframework.boot.*;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.*;
import org.springframework.data.jpa.repository.*;
import org.springframework.data.repository.query.Param;
import org.springframework.http.HttpStatus;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.server.ResponseStatusException;

@SpringBootApplication
public class App { public static void main(String[] a){ SpringApplication.run(App.class,a); } }

record Event(String eventId,String type,int version,String occurredAt,Map<String,Object> payload){
  static Event of(String type,Map<String,Object> p){ return new Event(UUID.randomUUID().toString(),type,1,Instant.now().toString(),p); }
  long num(String k){ return ((Number)payload.get(k)).longValue(); }
}
@Entity class Processed { @Id String eventId; Processed(){} Processed(String id){eventId=id;} }
interface ProcessedRepo extends JpaRepository<Processed,String>{}

@Configuration class Rabbit {
  @Bean MessageConverter converter(){ return new Jackson2JsonMessageConverter(); }
  @Bean Declarables topology(){
    var ex=new TopicExchange("shop.events"); var dlx=new TopicExchange("shop.dlx"); var dlq=new Queue("shop.dlq");
    var all=new ArrayList<Declarable>(List.of(ex,dlx,dlq,BindingBuilder.bind(dlq).to(dlx).with("#")));
    add(all,ex,"ride.driver-answer","driver.matched","driver.unavailable");
    return new Declarables(all);
  }
  private void add(List<Declarable> all,TopicExchange ex,String name,String... keys){
    var q=QueueBuilder.durable(name).deadLetterExchange("shop.dlx").build(); all.add(q);
    for(var k:keys) all.add(BindingBuilder.bind(q).to(ex).with(k));
  }
}

@Entity class Ride {
  @Id @GeneratedValue public Long id; public String passengerId; public double lat,lon; public String status="REQUESTED"; public Long driverId;
}
interface RideRepo extends JpaRepository<Ride,Long>{
  @Modifying @Query("update Ride r set r.status=:to, r.driverId=:driver where r.id=:id and r.status='REQUESTED'")
  int answer(@Param("id") Long id,@Param("to") String to,@Param("driver") Long driver);
}
record RideRequest(@NotBlank String passengerId,@NotNull Double lat,@NotNull Double lon){}

@RestController @RequestMapping("/api/v1/rides") class RideApi {
  private final RideRepo rides; private final RabbitTemplate mq;
  RideApi(RideRepo r,RabbitTemplate m){rides=r;mq=m;}
  @PostMapping @ResponseStatus(HttpStatus.CREATED) Ride create(@Valid @RequestBody RideRequest q){
    var r=new Ride(); r.passengerId=q.passengerId(); r.lat=q.lat(); r.lon=q.lon(); r=rides.save(r);
    mq.convertAndSend("shop.events","ride.requested",Event.of("RideRequested",Map.of("rideId",r.id,"passengerId",r.passengerId,"lat",r.lat,"lon",r.lon)));
    return r;
  }
  @GetMapping("/{id}") Ride get(@PathVariable Long id){ return rides.findById(id).orElseThrow(()->new ResponseStatusException(HttpStatus.NOT_FOUND)); }
  @PostMapping("/{id}/start") Ride start(@PathVariable Long id){ return move(id,"MATCHED","STARTED","ride.started","RideStarted"); }
  @PostMapping("/{id}/complete") Ride complete(@PathVariable Long id){ return move(id,"STARTED","COMPLETED","ride.completed","RideCompleted"); }
  private Ride move(Long id,String from,String to,String key,String type){
    var r=get(id); if(!r.status.equals(from)) throw new ResponseStatusException(HttpStatus.CONFLICT,"statut actuel : "+r.status);
    r.status=to; r=rides.save(r);
    mq.convertAndSend("shop.events",key,Event.of(type,Map.of("rideId",r.id,"driverId",r.driverId)));
    return r;
  }
}
@org.springframework.stereotype.Component class Listeners {
  private final RideRepo rides; private final ProcessedRepo done;
  Listeners(RideRepo r,ProcessedRepo d){rides=r;done=d;}
  @RabbitListener(queues="ride.driver-answer") @Transactional public void on(Event e){
    if(done.existsById(e.eventId())) return;
    boolean ok=e.type().equals("DriverMatched");
    rides.answer(e.num("rideId"),ok?"MATCHED":"NO_DRIVER",ok?e.num("driverId"):null);
    done.save(new Processed(e.eventId()));
  }
}
