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
    add(all,ex,"matching.ride-requested","ride.requested");
    add(all,ex,"matching.ride-completed","ride.completed");
    return new Declarables(all);
  }
  private void add(List<Declarable> all,TopicExchange ex,String name,String... keys){
    var q=QueueBuilder.durable(name).deadLetterExchange("shop.dlx").build(); all.add(q);
    for(var k:keys) all.add(BindingBuilder.bind(q).to(ex).with(k));
  }
}

@Entity class Driver { @Id public Long id; public double lat,lon; public boolean available=true; public Long rideId; }
interface DriverRepo extends JpaRepository<Driver,Long>{
  List<Driver> findByAvailableTrue();
  boolean existsByRideId(Long rideId);
  @Modifying @Query("update Driver d set d.available=false, d.rideId=:ride where d.id=:id and d.available=true")
  int reserve(@Param("id") Long id,@Param("ride") Long ride);
  @Modifying @Query("update Driver d set d.available=true, d.rideId=null where d.id=:id and d.rideId=:ride")
  int release(@Param("id") Long id,@Param("ride") Long ride);
}
record Position(@NotNull Double lat,@NotNull Double lon){}

@RestController @RequestMapping("/api/v1/drivers") class DriverApi {
  private final DriverRepo drivers; DriverApi(DriverRepo d){drivers=d;}
  @PutMapping("/{id}/position") Driver move(@PathVariable Long id,@Valid @RequestBody Position p){
    var d=drivers.findById(id).orElseGet(()->{var n=new Driver(); n.id=id; return n;});
    d.lat=p.lat(); d.lon=p.lon(); return drivers.save(d);
  }
  @GetMapping List<Driver> all(){ return drivers.findAll(); }
}
@org.springframework.stereotype.Component class Listeners {
  private final DriverRepo drivers; private final ProcessedRepo done; private final RabbitTemplate mq;
  Listeners(DriverRepo d,ProcessedRepo p,RabbitTemplate m){drivers=d;done=p;mq=m;}
  @RabbitListener(queues="matching.ride-requested") @Transactional public void requested(Event e){
    if(done.existsById(e.eventId())) return;
    if("fail".equals(e.payload().get("passengerId"))) throw new IllegalStateException("echec simule");
    long ride=e.num("rideId");
    double lat=((Number)e.payload().get("lat")).doubleValue(), lon=((Number)e.payload().get("lon")).doubleValue();
    if(!drivers.existsByRideId(ride)){
      Long chosen=null;
      var near=drivers.findByAvailableTrue().stream().sorted(Comparator.comparingDouble((Driver d)->Math.hypot(d.lat-lat,d.lon-lon))).map(d->d.id).toList();
      for(var id:near) if(drivers.reserve(id,ride)==1){ chosen=id; break; }
      if(chosen==null) mq.convertAndSend("shop.events","driver.unavailable",Event.of("DriverUnavailable",Map.of("rideId",ride)));
      else mq.convertAndSend("shop.events","driver.matched",Event.of("DriverMatched",Map.of("rideId",ride,"driverId",chosen)));
    }
    done.save(new Processed(e.eventId()));
  }
  @RabbitListener(queues="matching.ride-completed") @Transactional public void completed(Event e){
    if(done.existsById(e.eventId())) return;
    drivers.release(e.num("driverId"),e.num("rideId"));
    done.save(new Processed(e.eventId()));
  }
}
